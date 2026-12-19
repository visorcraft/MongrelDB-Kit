fn main() {
    if let Err(e) = conformance_runner::run_conformance() {
        eprintln!("conformance suite failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_phase1_dml() {
        eprintln!("phase 1 DML conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_aggregates() {
        eprintln!("aggregate conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_joins() {
        eprintln!("join conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_ctes() {
        eprintln!("CTE conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_subqueries() {
        eprintln!("subquery conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_contains() {
        eprintln!("contains (FM) conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_ann() {
        eprintln!("ANN conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_sparse() {
        eprintln!("sparse conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_search_must() {
        eprintln!("search must conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_null_filter() {
        eprintln!("null filter conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_like() {
        eprintln!("like (FmContainsAll) conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_encrypted() {
        eprintln!("encrypted conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_key_encoding() {
        eprintln!("key encoding conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_migration_failure() {
        eprintln!("migration failure conformance failed: {}", e);
        std::process::exit(1);
    }
    if let Err(e) = conformance_runner::run_remote() {
        eprintln!("remote conformance failed: {}", e);
        std::process::exit(1);
    }
    println!("conformance suite passed");
}
