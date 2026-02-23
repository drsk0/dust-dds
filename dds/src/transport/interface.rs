use crate::{dcps::channels::mpsc::MpscSender, transport::types::Locator};
use alloc::{boxed::Box, string::String, sync::Arc, vec::Vec};
use core::{future::Future, pin::Pin};

pub trait WriteMessage {
    fn write_message(
        &self,
        buf: &[u8],
        locators: &[Locator],
    ) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

/// Trait for connecting to remote SHM segments.
///
/// Used by the discovery layer to connect to same-host publisher segments.
pub trait ShmReceiverConnector: Send + Sync {
    /// Connect to a remote publisher's segment.
    fn connect_to_segment(&self, segment_name: &str) -> Result<(), String>;

    /// Disconnect from a remote segment.
    fn disconnect_from_segment(&self, segment_name: &str);

    /// Check if connected to a segment.
    fn is_connected(&self, segment_name: &str) -> bool;
}

pub struct RtpsTransportParticipant {
    pub message_writer: Box<dyn WriteMessage + Send + Sync>,
    pub default_unicast_locator_list: Vec<Locator>,
    pub metatraffic_unicast_locator_list: Vec<Locator>,
    pub metatraffic_multicast_locator_list: Vec<Locator>,
    pub default_multicast_locator_list: Vec<Locator>,
    pub fragment_size: usize,
    /// Optional SHM receiver for connecting to same-host publisher segments.
    pub shm_receiver: Option<Box<dyn ShmReceiverConnector>>,
}

pub trait TransportParticipantFactory: Send + 'static {
    fn create_participant(
        &self,
        domain_id: i32,
        data_channel_sender: MpscSender<Arc<[u8]>>,
    ) -> impl Future<Output = RtpsTransportParticipant> + Send;
}
