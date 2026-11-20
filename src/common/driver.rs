use std::thread::JoinHandle;

struct QevyConnection {
    inner: quinn_proto::Connection
}

pub(crate) struct QuicDriver {
    
}

impl QuicDriver {
    pub(crate) fn start(self) -> JoinHandle<()> {
        todo!()
    }
}
