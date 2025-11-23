use anyhow::Result;
use indicatif::{ProgressBar, ProgressStyle, style};
use lazy_static::lazy_static;
use openai::{
    Credentials,
    embeddings::{Embedding, Embeddings},
};
use qdrant_client::{
    Payload, Qdrant, QdrantBuilder,
    qdrant::{PointStruct, UpsertPointsBuilder, Value},
};
use rayon::prelude::*;
use serde::Deserialize;
use std::{
    fs::{self, DirEntry},
    result,
};
use tokio::{spawn, task::JoinSet};
use tracing::info_span;
use tracing::{Span, error, info, level_filters::LevelFilter};
use tracing_indicatif::{IndicatifLayer, span_ext::IndicatifSpanExt};
use tracing_subscriber::{filter, layer::SubscriberExt, util::SubscriberInitExt};
#[allow(unused)]
#[derive(Debug, Deserialize)]
struct SimplePoem {
    id: String,
    title: Option<String>,
    body: Vec<SimpleLine>,
}
#[allow(unused)]
#[derive(Debug, Deserialize)]
struct SimpleLine {
    id: usize,
    text: String,
}
lazy_static! {
    static ref QD_CLIENT: Qdrant = Qdrant::from_url("http://192.168.100.50:6334")
        .build()
        .unwrap();
    static ref EMBED_EDNPOINT: Credentials = Credentials::new("", "http://192.168.100.50:3000");
}
static PERMIT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(32);
#[tokio::main]
async fn main() -> Result<()> {
    // let entrys = fs::read_dir("ru")
    //     .unwrap()
    //     .filter_map(|e| e.ok())
    //     .collect::<Vec<DirEntry>>();
    // let style = style::ProgressStyle::with_template(
    //     "[{elapsed_precise}]  {bar:40.cyan/blue} {pos}/{len} {wide_msg:} {eta}",
    // )
    // .unwrap();
    // let bar = ProgressBar::new(entrys.len() as u64).with_style(style);
    // let max_len = entrys
    //     .par_iter()
    //     .filter_map(|e| {
    //         let poem: SimplePoem =
    //             serde_json::from_str(&fs::read_to_string(e.path()).unwrap()).unwrap();
    //         let max = poem.body.iter().map(|line| line.text.len()).max();
    //         bar.inc(1);
    //         bar.set_message(format!("{}",poem.title.unwrap_or_default()));

    //         max
    //     })
    //     .max();
    // println!("{:?}", max_len);

    let indicatif_layer = IndicatifLayer::new();

    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_writer(indicatif_layer.get_stderr_writer()))
        .with(indicatif_layer)
        .with(filter::LevelFilter::from_level(tracing::Level::INFO))
        .init();
    let header_span = info_span!("header");
    header_span
        .pb_set_style(&ProgressStyle::with_template("{wide_bar} {pos}/{len} {msg}").unwrap());
    header_span.pb_set_length(45562);
    header_span.pb_set_message("Processing items");
    header_span.pb_set_finish_message("All items processed");
    let header_span_enter = header_span.enter();

    // let sp: SimplePoem =
    //     serde_json::from_str(&fs::read_to_string("./ru/xviii-019.json").unwrap()).unwrap();
    // let points = poem_to_point(sp).await?;
    // upsert_point(points).await?;

    let mut upsert_tasks = JoinSet::new();
    let entrys = fs::read_dir("ru")
        .unwrap()
        .filter_map(|e| e.ok())
        .collect::<Vec<DirEntry>>();
    for entry in entrys {
        let sp: SimplePoem = serde_json::from_str(&fs::read_to_string(entry.path())?)?;
        let po = poem_to_point(sp).await;
        match po {
            Ok(points) => {
                upsert_tasks.spawn(async {
                    if let Err(e) = upsert_point(points).await {
                        error!("upsert error: {}", e);
                    }
                });
            }
            Err(e) => {
                error!("embed error: {}", e.to_string());
            }
        }
        Span::current().pb_inc(1);
    }
    let _t = upsert_tasks.join_all().await;

    Ok(())
}
use futures::stream::{self, StreamExt};

async fn poem_to_point(poem: SimplePoem) -> Result<Vec<PointStruct>> {
    let title = poem.title.unwrap_or("unnamed".to_string());
    let lines: Vec<&str> = poem.body.iter().map(|line| line.text.as_str()).collect();
    Span::current().pb_set_message(format!("Processing {}", &title).as_str());
    // 创建并行处理的 future 流
    let points = stream::iter(lines)
        .map(|line| async {
            // 获取许可
            let _permit = PERMIT.acquire().await.unwrap();


            let embed: Vec<f32> =
                Embedding::create("Qwen3-Embedding-0.6B", line, "user", EMBED_EDNPOINT.clone())
                    .await?
                    .vec
                    .into_iter()
                    .map(|v| v as f32)
                    .collect();

            Ok(PointStruct::new(
                uuid::Uuid::new_v3(&uuid::Uuid::NAMESPACE_DNS, line.as_bytes()).to_string(),
                embed,
                [("title", title.clone().into()), ("line", line.into())],
            ))
        })
        .buffer_unordered(32)
        .collect::<Vec<Result<_>>>()
        .await
        .into_iter()
        .filter(|a| a.is_ok())
        .collect();

    points
}
async fn upsert_point(points: Vec<PointStruct>) -> Result<()> {
    QD_CLIENT
        .upsert_points(UpsertPointsBuilder::new("ru-poetree", points))
        .await?;
    Ok(())
}
