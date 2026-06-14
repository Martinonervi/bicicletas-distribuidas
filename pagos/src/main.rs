fn main() {
    let system = actix::System::new();
    system.block_on(async {
        pagos::run("127.0.0.1:8081").await;
    });
    system.run().unwrap();
}
