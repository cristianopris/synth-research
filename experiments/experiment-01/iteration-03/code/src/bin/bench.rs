fn main() {
    // Display, not Debug: preflight failures are multi-line operator instructions.
    if let Err(error) = synth_social::bench::run() {
        eprintln!("Error: {error}");
        std::process::exit(1);
    }
}
