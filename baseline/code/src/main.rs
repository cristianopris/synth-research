use std::{env, error::Error, time::Duration};

use postgres::{Config, NoTls};

fn main() -> Result<(), Box<dyn Error>> {
    let database_url =
        env::var("DATABASE_URL").map_err(|_| "DATABASE_URL is required; see .env.example")?;
    let mut config: Config = database_url.parse()?;
    config.connect_timeout(Duration::from_secs(5));

    let mut client = config.connect(NoTls)?;
    let row = client.query_one("SELECT current_database(), 1::integer", &[])?;
    let database: &str = row.get(0);
    let value: i32 = row.get(1);
    println!("Connected to {database}; SELECT 1 = {value}");

    Ok(())
}
