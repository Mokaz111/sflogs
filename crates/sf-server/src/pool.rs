use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use tokio::sync::oneshot;

type Job = Box<dyn FnOnce() + Send + 'static>;

#[derive(Clone)]
pub struct Pool(mpsc::SyncSender<Job>);

pub struct Workers(Vec<thread::JoinHandle<()>>);

impl Workers {
    pub fn join(self) {
        for worker in self.0 {
            worker.join().expect("worker panicked");
        }
    }
}

impl Pool {
    pub fn new(name: &str, workers: usize) -> std::io::Result<(Self, Workers)> {
        let (sender, receiver) = mpsc::sync_channel::<Job>(workers);
        let receiver = Arc::new(Mutex::new(receiver));
        let mut handles = Vec::new();
        for n in 0..workers {
            let receiver = receiver.clone();
            let handle = thread::Builder::new()
                .name(format!("{name}-{n}"))
                .spawn(move || {
                    loop {
                        let job = receiver.lock().unwrap().recv();
                        match job {
                            Ok(job) => job(),
                            Err(_) => break,
                        }
                    }
                })?;
            handles.push(handle);
        }
        Ok((Self(sender), Workers(handles)))
    }

    pub fn submit(&self, job: impl FnOnce() + Send + 'static) -> Result<(), ()> {
        self.0.try_send(Box::new(job)).map_err(|_| ())
    }

    pub async fn run<T: Send + 'static>(
        &self,
        job: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, ()> {
        let (send, recv) = oneshot::channel();
        self.submit(move || {
            let _ = send.send(job());
        })?;
        recv.await.map_err(|_| ())
    }
}
