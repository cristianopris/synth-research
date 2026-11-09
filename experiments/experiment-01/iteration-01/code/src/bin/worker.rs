fn main() -> Result<(), synth_social::common::AnyError> {
    synth_social::common::start_telemetry(9181)?;
    let config = synth_social::common::Config::from_env()?;
    let shard: usize = std::env::var("SHARD_ID")?.parse()?;
    if shard > 3 {
        return Err("SHARD_ID must be 0..3".into());
    }
    synth_social::worker::run(config, shard)
}
