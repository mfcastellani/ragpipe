use async_trait::async_trait;
use ragpipe::chunk::Chars;
use ragpipe::embed::embed_with;
use ragpipe::error::Result;
use ragpipe::prelude::*;

/// Always returns this many vectors.
struct Fixed(usize);

#[async_trait]
impl Embedder for Fixed {
    fn model(&self) -> String {
        "fixed".into()
    }

    async fn embed(&self, _texts: &[String]) -> Result<Vec<Vec<f32>>> {
        Ok(vec![vec![1.0]; self.0])
    }
}

#[tokio::test]
async fn wrong_number_of_vectors_is_an_error() {
    assert_eq!(Fixed(1).embed_query("a").await.unwrap(), [1.0]);
    assert!(Fixed(0).embed_query("a").await.is_err());

    let pipeline = TextChunker::new(Chars, 100)
        .pipe(Batcher::new(4))
        .pipe(embed_with(Fixed(3)))
        .map(|_| ());
    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipeline);
    tx.send(Document::new("a", "one chunk")).await.unwrap();
    drop(tx);
    let error = handle.await.unwrap().unwrap_err().to_string();
    assert!(error.contains("3 vectors for 1 texts"), "{error}");
}
