fn main() {
    let m = boring::ssl::SslMethod::tls_client();
    println!("boring-ok {:?}", m);
}
