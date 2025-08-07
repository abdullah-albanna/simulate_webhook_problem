use axum::{Json, Router, extract::State, response::IntoResponse, routing::post};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc};

async fn handle_webhook(
    State(app): State<Arc<AppState>>,
    Json(data): Json<Data>,
) -> impl IntoResponse {
    app.sender.send(data).await.unwrap();

    let mut completed = app.completed.lock().await;
    while !*completed {
        completed = app.cond_var.wait(completed).await;
    }

    *completed = false; // Reset for next request

    if let Some(data) = app.reciver.lock().await.recv().await {
        return json!(data).to_string();
    }
    "no response".into()
}

async fn incoming(State(state): State<Arc<AppState>>, Json(data): Json<Data>) -> impl IntoResponse {
    println!("incoming webhook received");
    println!("{data:#?}");
    state.sender.send(data).await.unwrap();

    // Notify waiting requests
    let mut completed = state.completed.lock().await;

    *completed = true;
    state.cond_var.notify_one();
    "ok"
}

#[derive(Deserialize, Serialize)]
struct ExtWebHook {
    url: String,
    data: Data,
}

async fn external_webhook(Json(payload): Json<ExtWebHook>) -> impl IntoResponse {
    // simulate work with async sleep
    tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;

    let response = reqwest::Client::new()
        .post(payload.url)
        .header("Content-Type", "application/json")
        .json(&json!({
            "name": "this message from an external webhook"
        }))
        .send()
        .await
        .unwrap();

    match response.error_for_status() {
        Ok(_) => "external webhook sent successfully",
        Err(e) => {
            eprintln!("Failed to send external webhook: {}", e);
            "failed to send external webhook"
        }
    }
}

async fn background_task(receiver: Arc<Mutex<mpsc::Receiver<Data>>>) {
    while let Some(data) = receiver.lock().await.recv().await {
        let response = reqwest::Client::new()
            .post("http://localhost:8080/ext_webhook")
            .header("Content-Type", "application/json")
            .json(&ExtWebHook {
                url: "http://localhost:8080/incoming".to_string(),
                data,
            })
            .send()
            .await;

        if let Err(e) = response {
            eprintln!("Background task failed to send request: {}", e);
        }
    }
}

#[derive(Deserialize, Debug, Serialize, Clone)]
struct Data {
    name: String,
}

struct AppState {
    sender: mpsc::Sender<Data>,
    reciver: Arc<Mutex<mpsc::Receiver<Data>>>,
    completed: Mutex<bool>,
    cond_var: tokio_condvar::Condvar,
}

#[tokio::main]
async fn main() {
    // Create channel for communication between handlers and background task
    let (tx, rx) = mpsc::channel(32);

    let rx = Arc::new(Mutex::new(rx));
    let state = Arc::new(AppState {
        sender: tx,
        reciver: Arc::clone(&rx),
        completed: Mutex::new(false),
        cond_var: tokio_condvar::Condvar::new(),
    });

    tokio::spawn(async move {
        background_task(Arc::clone(&rx)).await;
    });

    let app = Router::new()
        .route("/webhook", post(handle_webhook))
        .route("/incoming", post(incoming))
        .route("/ext_webhook", post(external_webhook))
        .with_state(state);

    let listener = TcpListener::bind("localhost:8080").await.unwrap();
    println!("Server running on http://localhost:8080");

    axum::serve(listener, app.into_make_service())
        .await
        .unwrap();
}
