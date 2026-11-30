//! `cambiumdb-demo`: walkthrough, bench and cold-start over any backend. See `cambiumdb_engine::demo`.
#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    if let Err(e) = cambiumdb_engine::demo::run(&args, &mut std::io::stdout()).await {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
