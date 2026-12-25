pub fn get_file_stem(path: &str) -> &str {
    std::path::Path::new(path)
        .file_stem()
        .map(|f| f.to_str().unwrap())
        .unwrap()
}
