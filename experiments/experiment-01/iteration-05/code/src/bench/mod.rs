pub mod evaluation;
pub mod fixture;
pub mod history;
pub mod oracle;
pub mod preflight;
pub mod sampler;
pub mod workload;
use crate::common::AnyError;
pub fn run() -> Result<(), AnyError> {
    crate::common::start_telemetry(9181)?;
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|a| a == "large-graph-acceptance") {
        let result = crate::api::graph_acceptance::large_only(crate::common::Config::from_env()?)?;
        println!("{result}");
        return Ok(());
    }
    if args.first().is_some_and(|a| a == "api-contract-acceptance") {
        let config = crate::common::Config::from_env()?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let result = runtime.block_on(crate::api::acceptance::contract(config))?;
        std::fs::create_dir_all("/results")?;
        std::fs::write(
            "/results/api-contract.json",
            serde_json::to_vec_pretty(&result)?,
        )?;
        println!("{result}");
        Ok(())
    } else if args.first().is_some_and(|a| a == "paging-acceptance") {
        let result = crate::api::graph_acceptance::paging(crate::common::Config::from_env()?)?;
        std::fs::create_dir_all("/results")?;
        std::fs::write(
            "/results/paging-acceptance.json",
            serde_json::to_vec_pretty(&result)?,
        )?;
        println!("{result}");
        Ok(())
    } else if args.first().is_some_and(|a| a == "graph-acceptance") {
        let result = crate::api::graph_acceptance::run(crate::common::Config::from_env()?)?;
        std::fs::create_dir_all("/results")?;
        std::fs::write(
            "/results/graph-acceptance.json",
            serde_json::to_vec_pretty(&result)?,
        )?;
        println!("{result}");
        Ok(())
    } else if args.first().is_some_and(|a| a == "api-acceptance") {
        let config = crate::common::Config::from_env()?;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let result = rt.block_on(crate::api::acceptance::run(config))?;
        std::fs::create_dir_all("/results")?;
        std::fs::write(
            "/results/api-acceptance.json",
            serde_json::to_vec_pretty(&result)?,
        )?;
        println!("{result}");
        Ok(())
    } else if args.first().is_some_and(|a| a == "probe") {
        let mut args = args;
        args.push("--probe".into());
        workload::run(&args)
    } else if args.first().is_some_and(|a| a == "preflight") {
        let mut args = args;
        args.push("--preflight-only".into());
        workload::run(&args)
    } else {
        workload::run(&args)
    }
}
