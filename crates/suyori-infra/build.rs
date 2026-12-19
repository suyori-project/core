fn main() {
    // sqlx::migrate! watches files it has already seen. Also watch the directory
    // so an incremental build includes newly added migrations.
    println!("cargo:rerun-if-changed=migrations");
}
