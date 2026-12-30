#![allow(clippy::unwrap_used, clippy::expect_used)]

use es_dcb_sqlite::{
    CommandRetryConfig, DcbStore, NewEvent, Query, SqliteEventStore, execute_command,
};
use serde_json::json;

#[tokio::main]
async fn main() {
    let store = SqliteEventStore::in_memory()
        .await
        .expect("in-memory sqlite");
    store.initialize_schema().await.expect("init schema");

    let boundary = Query::types_and_tags(["CourseCreated", "StudentEnrolled"], ["course:cs101"]);

    let stored = execute_command(
        &store,
        &boundary,
        || 0usize,
        |enrolled, ev| {
            if ev.event_type == "StudentEnrolled" {
                enrolled + 1
            } else {
                enrolled
            }
        },
        |&enrolled| -> Result<Vec<NewEvent>, &'static str> {
            if enrolled >= 30 {
                return Err("COURSE_FULL");
            }
            Ok(vec![NewEvent::new(
                "StudentEnrolled",
                json!({"studentId": "s-42", "courseId": "cs101"}),
                ["course:cs101", "student:s-42"],
            )])
        },
        CommandRetryConfig::default(),
    )
    .await
    .expect("enroll student");

    println!(
        "Appended event {} at global_position {}",
        stored[0].event_type, stored[0].global_position
    );

    let loaded = store.load(&boundary).await.unwrap();
    println!("Boundary now holds {} event(s).", loaded.events.len());
}
