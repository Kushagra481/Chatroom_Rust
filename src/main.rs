use axum::{
    extract::{
        ws::{WebSocket, WebSocketUpgrade, Message},
        State, Query,
    },
    response::IntoResponse,
    routing::get,
    Router,
};
use futures::{StreamExt, SinkExt};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{broadcast, RwLock, mpsc};
use tower_http::services::ServeDir;
use uuid::Uuid;

// Message types for WebSocket communication
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ChatMessage {
    #[serde(rename = "join")]
    Join {
        username: String,
        room: String,
    },
    #[serde(rename = "message")]
    Message {
        content: String,
        room: String,
    },
    #[serde(rename = "typing")]
    Typing {
        room: String,
        is_typing: bool,
    },
    #[serde(rename = "leave")]
    Leave {
        room: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredMessage {
    pub id: String,
    pub username: String,
    pub content: String,
    pub room: String,
    pub timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ServerMessage {
    #[serde(rename = "message")]
    Message(StoredMessage),
    #[serde(rename = "user_joined")]
    UserJoined {
        username: String,
        room: String,
        user_count: usize,
    },
    #[serde(rename = "user_left")]
    UserLeft {
        username: String,
        room: String,
        user_count: usize,
    },
    #[serde(rename = "chat_history")]
    ChatHistory {
        messages: Vec<StoredMessage>,
    },
    #[serde(rename = "typing")]
    Typing {
        username: String,
        room: String,
        is_typing: bool,
    },
    #[serde(rename = "error")]
    Error {
        message: String,
    },
}

#[derive(Debug, Clone)]
pub struct User {
    pub id: Uuid,
    pub username: String,
    pub room: String,
}

#[derive(Clone)]
struct AppState {
    // Room-specific broadcast channels
    room_channels: Arc<RwLock<HashMap<String, broadcast::Sender<ServerMessage>>>>,
    // Active users per room
    room_users: Arc<RwLock<HashMap<String, HashMap<Uuid, User>>>>,
    // Message storage (in production, use a proper database)
    message_store: Arc<RwLock<Vec<StoredMessage>>>,
}

impl AppState {
    fn new() -> Self {
        Self {
            room_channels: Arc::new(RwLock::new(HashMap::new())),
            room_users: Arc::new(RwLock::new(HashMap::new())),
            message_store: Arc::new(RwLock::new(Vec::new())),
        }
    }

    async fn get_or_create_room_channel(&self, room: &str) -> broadcast::Sender<ServerMessage> {
        let mut channels = self.room_channels.write().await;
        channels.entry(room.to_string())
            .or_insert_with(|| broadcast::channel(100).0)
            .clone()
    }

    async fn add_user(&self, user: User) {
        let mut room_users = self.room_users.write().await;
        room_users.entry(user.room.clone())
            .or_insert_with(HashMap::new)
            .insert(user.id, user);
    }

    async fn remove_user(&self, user_id: Uuid, room: &str) -> Option<User> {
        let mut room_users = self.room_users.write().await;
        if let Some(users_in_room) = room_users.get_mut(room) {
            let user = users_in_room.remove(&user_id);
            if users_in_room.is_empty() {
                room_users.remove(room);
            }
            user
        } else {
            None
        }
    }

    async fn get_room_user_count(&self, room: &str) -> usize {
        let room_users = self.room_users.read().await;
        room_users.get(room).map(|users| users.len()).unwrap_or(0)
    }

    async fn store_message(&self, message: StoredMessage) {
        let mut store = self.message_store.write().await;
        store.push(message);
        
        // Keep only last 1000 messages per room to prevent memory issues
        // In production, implement proper database storage with pagination
        if store.len() > 1000 {
            let len = store.len();
            store.drain(0..len - 1000);
        }
    }

    async fn get_recent_messages(&self, room: &str, limit: usize) -> Vec<StoredMessage> {
        let store = self.message_store.read().await;
        store.iter()
            .filter(|msg| msg.room == room)
            .rev()
            .take(limit)
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect()
    }
}

#[derive(Deserialize)]
struct WsQuery {
    username: Option<String>,
    room: Option<String>,
}

#[tokio::main]
async fn main() {
    let state = AppState::new();

    let app = Router::new()
        .route("/ws", get(ws_handler))
        .with_state(state.clone())
        .nest_service("/", ServeDir::new("static"));

    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));
    println!("🚀 Enhanced Chat Server running at http://{}", addr);
    println!("📡 WebSocket endpoint: ws://{}/ws", addr);

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    Query(params): Query<WsQuery>,
) -> impl IntoResponse {
    // Validate initial parameters
    let username = params.username.unwrap_or_else(|| format!("Anonymous_{}", Uuid::new_v4().simple()));
    let room = params.room.unwrap_or_else(|| "general".to_string());

    ws.on_upgrade(move |socket| handle_socket(socket, state, username, room))
}

async fn handle_socket(stream: WebSocket, state: AppState, initial_username: String, initial_room: String) {
    let (mut sender, mut receiver) = stream.split();
    let user_id = Uuid::new_v4();
    
    // Create an mpsc channel to signal room changes
    let (room_tx, mut room_rx) = mpsc::channel(1);
    
    // Create initial user
    let user = User {
        id: user_id,
        username: initial_username,
        room: initial_room.clone(),
    };

    println!("🔌 New WebSocket connection: {} in room '{}'", user.username, user.room);

    // Initial join
    let initial_broadcast_rx = state.get_or_create_room_channel(&user.room).await.subscribe();
    state.add_user(user.clone()).await;

    // Send history to new user
    let recent_messages = state.get_recent_messages(&user.room, 50).await;
    let history_msg = ServerMessage::ChatHistory {
        messages: recent_messages,
    };
    if let Ok(json_msg) = serde_json::to_string(&history_msg) {
        let _ = sender.send(Message::Text(json_msg)).await;
    }

    // Broadcast user joined
    let user_count = state.get_room_user_count(&user.room).await;
    let join_msg = ServerMessage::UserJoined {
        username: user.username.clone(),
        room: user.room.clone(),
        user_count,
    };
    let _ = state.get_or_create_room_channel(&user.room).await.send(join_msg);
    println!("✅ {} joined room '{}' (users: {})", user.username, user.room, user_count);
    
    let state_clone_for_send = state.clone();
    let user_for_send = user.clone();

    // Task 1: forward room messages to client
    let mut send_task = tokio::spawn(async move {
        let mut room_broadcast_rx = initial_broadcast_rx;
        loop {
            tokio::select! {
                // Receive a new room's broadcast receiver from the recv_task
                new_room_rx = room_rx.recv() => {
                    if let Some(new_rx) = new_room_rx {
                        room_broadcast_rx = new_rx;
                        if sender.send(Message::Text(serde_json::to_string(&ServerMessage::ChatHistory {
                            messages: state_clone_for_send.get_recent_messages(&user_for_send.room, 50).await,
                        }).unwrap())).await.is_err() {
                            break;
                        }
                    } else {
                        // Channel closed, terminate the task
                        break;
                    }
                }
                // Receive a message from the current room's broadcast channel
                msg = room_broadcast_rx.recv() => {
                    match msg {
                        Ok(msg) => {
                            let json_msg = serde_json::to_string(&msg).unwrap_or_else(|_| "{}".to_string());
                            if sender.send(Message::Text(json_msg)).await.is_err() {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }
    });

    let state_clone_for_recv = state.clone();
    let mut current_user = user.clone();

    // Create a oneshot channel to send the final user state back
    let (final_user_tx, final_user_rx) = tokio::sync::oneshot::channel();

    // Task 2: handle client messages
    let mut recv_task = tokio::spawn(async move {
        let mut final_user = current_user;
        while let Some(Ok(msg)) = receiver.next().await {
            if let Message::Text(text) = msg {
                if let Ok(chat_msg) = serde_json::from_str::<ChatMessage>(&text) {
                    let prev_room = final_user.room.clone();
                    match handle_chat_message(&state_clone_for_recv, &mut final_user, chat_msg, &room_tx).await {
                        Ok(()) => {
                            // If the user changed rooms, send a new broadcast receiver to the send_task
                            if prev_room != final_user.room {
                                let new_rx = state_clone_for_recv.get_or_create_room_channel(&final_user.room).await.subscribe();
                                if let Err(_) = room_tx.send(new_rx).await {
                                    eprintln!("Failed to send new broadcast receiver to send task.");
                                    break;
                                }
                            }
                        },
                        Err(e) => {
                            eprintln!("Error handling message: {}", e);
                            break;
                        }
                    }
                }
            } else if let Message::Close(_) = msg {
                break;
            }
        }
        // Send the final user object back before the task ends
        let _ = final_user_tx.send(final_user);
    });

    // Cleanup when connection closes
    tokio::select! {
        _ = (&mut send_task) => {
            recv_task.abort();
        },
        _ = (&mut recv_task) => {
            send_task.abort();
        },
    }

    // Await the final user state from the recv_task
    let final_user = final_user_rx.await.unwrap_or_else(|_| user);

    // User disconnected - cleanup
    let _ = leave_room(&state, &final_user).await;
    println!("👋 User disconnected: {} from room '{}'", final_user.username, final_user.room);
}

// `join_room` is no longer needed as a separate function, its logic is inlined in `handle_socket` and `handle_chat_message`
async fn leave_room(state: &AppState, user: &User) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Remove user from room
    state.remove_user(user.id, &user.room).await;

    // Get room channel and broadcast leave message
    let room_tx = state.get_or_create_room_channel(&user.room).await;
    let user_count = state.get_room_user_count(&user.room).await;
    let leave_msg = ServerMessage::UserLeft {
        username: user.username.clone(),
        room: user.room.clone(),
        user_count,
    };
    let _ = room_tx.send(leave_msg);

    println!("👋 {} left room '{}' (users: {})", user.username, user.room, user_count);
    Ok(())
}

async fn handle_chat_message(
    state: &AppState,
    current_user: &mut User,
    msg: ChatMessage,
    room_tx: &mpsc::Sender<broadcast::Receiver<ServerMessage>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    match msg {
        ChatMessage::Join { username, room } => {
            // Leave current room
            leave_room(state, &current_user).await?;

            // Join new room
            current_user.username = username;
            current_user.room = room;
            state.add_user(current_user.clone()).await;

            // Broadcast user joined message
            let user_count = state.get_room_user_count(&current_user.room).await;
            let join_msg = ServerMessage::UserJoined {
                username: current_user.username.clone(),
                room: current_user.room.clone(),
                user_count,
            };
            let _ = state.get_or_create_room_channel(&current_user.room).await.send(join_msg);
            
            // Send new broadcast receiver to the send_task
            let new_rx = state.get_or_create_room_channel(&current_user.room).await.subscribe();
            room_tx.send(new_rx).await?;
            
            println!("✅ {} joined room '{}' (users: {})", current_user.username, current_user.room, user_count);
        }

        ChatMessage::Message { content, room } => {
            if current_user.room == room {
                let stored_msg = StoredMessage {
                    id: Uuid::new_v4().to_string(),
                    username: current_user.username.clone(),
                    content,
                    room: room.clone(),
                    timestamp: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs(),
                };

                state.store_message(stored_msg.clone()).await;
                let room_tx = state.get_or_create_room_channel(&room).await;
                let server_msg = ServerMessage::Message(stored_msg);
                let _ = room_tx.send(server_msg);
            }
        }

        ChatMessage::Typing { room, is_typing } => {
            if current_user.room == room {
                let room_tx = state.get_or_create_room_channel(&room).await;
                let typing_msg = ServerMessage::Typing {
                    username: current_user.username.clone(),
                    room,
                    is_typing,
                };
                let _ = room_tx.send(typing_msg);
            }
        }

        ChatMessage::Leave { room } => {
            if current_user.room == room {
                let _ = leave_room(state, &current_user).await;
            }
        }
    }

    Ok(())
}