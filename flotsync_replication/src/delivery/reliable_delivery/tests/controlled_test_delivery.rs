//! Captures staged delivery requests so runtime tests can control their replies.

use super::super::{
    ReliableDeliveryBatchHandle,
    ReliableDeliveryMessage,
    ReliableDeliverySubmit,
    batch::{Operation, Reply},
};
use crate::delivery::contracts::{
    ReliableDeliveryBatchId,
    ReliableDeliveryPort,
    ReliableDeliveryPortRequest,
};
use kompact::prelude::*;
use std::sync::mpsc;

/// Carries requests from both the first-stage port and the resulting batch handle.
#[derive(Debug)]
pub(crate) enum ControlledDeliveryRequest {
    /// A client submitted a port request.
    Port(ReliableDeliveryPortRequest),
    /// A client used a batch handle.
    Batch(ControlledDeliveryBatchRequest),
}

/// Exposes a batch request and its reply to a runtime test.
#[derive(Debug)]
pub(crate) struct ControlledDeliveryBatchRequest {
    /// Identifies the batch selected by the client.
    pub(crate) batch_id: ReliableDeliveryBatchId,
    /// Identifies the operation submitted by the client.
    pub(crate) operation: ControlledDeliveryBatchOperation,
    /// Confirms or rejects the operation. Dropping this promise loses the reply.
    pub(crate) reply: Reply,
}

/// Identifies the batch operation a test can complete.
#[derive(Debug)]
pub(crate) enum ControlledDeliveryBatchOperation {
    /// Requests one additional write.
    Stage(ReliableDeliverySubmit),
    /// Requests publication of the batch.
    Publish,
    /// Requests discard of the batch.
    Discard,
}

/// Sends port and actor requests to a test without performing the work.
#[derive(ComponentDefinition)]
pub(crate) struct ControlledReliableDeliveryComponent {
    ctx: ComponentContext<Self>,
    delivery_port: ProvidedPort<ReliableDeliveryPort>,
    requests: mpsc::Sender<ControlledDeliveryRequest>,
}

impl ControlledReliableDeliveryComponent {
    pub(crate) fn new(requests: mpsc::Sender<ControlledDeliveryRequest>) -> Self {
        Self {
            ctx: ComponentContext::uninitialised(),
            delivery_port: ProvidedPort::uninitialised(),
            requests,
        }
    }

    /// Create a batch handle bound to this actor so tests can confirm a first-stage request.
    pub(crate) fn batch_handle(&self, id: ReliableDeliveryBatchId) -> ReliableDeliveryBatchHandle {
        ReliableDeliveryBatchHandle {
            provider: self.ctx.actor_ref(),
            id,
        }
    }
}

ignore_lifecycle!(ControlledReliableDeliveryComponent);

impl Provide<ReliableDeliveryPort> for ControlledReliableDeliveryComponent {
    fn handle(&mut self, request: ReliableDeliveryPortRequest) -> HandlerResult {
        self.requests
            .send(ControlledDeliveryRequest::Port(request))
            .expect("test delivery request observer should be alive");
        Handled::OK
    }
}

impl Actor for ControlledReliableDeliveryComponent {
    type Message = ReliableDeliveryMessage;

    fn receive_local(&mut self, request: Self::Message) -> HandlerResult {
        let operation = match request.operation {
            Operation::Stage { submit } => ControlledDeliveryBatchOperation::Stage(submit),
            Operation::Publish => ControlledDeliveryBatchOperation::Publish,
            Operation::Discard => ControlledDeliveryBatchOperation::Discard,
        };
        let request = ControlledDeliveryBatchRequest {
            batch_id: request.batch_id,
            operation,
            reply: request.reply,
        };
        self.requests
            .send(ControlledDeliveryRequest::Batch(request))
            .expect("test delivery request observer should be alive");
        Handled::OK
    }
}
