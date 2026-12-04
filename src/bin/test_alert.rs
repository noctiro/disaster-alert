//! 演练入口：`cargo build --features benchmarks --bin test-alert`
//!
//! 向真实数据库写入一条合成地震预警并投递，用来验证 Bark 通知与详情页。

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "disaster_alert=info".into()),
        )
        .init();
    disaster_alert::run_test_alert()
}
