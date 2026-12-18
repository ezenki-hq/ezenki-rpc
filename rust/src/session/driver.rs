use super::*;

pub(super) async fn run(
    transport: Arc<dyn Transport>,
    mut commands: mpsc::UnboundedReceiver<Command>,
    command_tx: mpsc::UnboundedSender<Command>,
    incoming: RequestQueue,
    terminal: watch::Sender<Option<Error>>,
    retry_interval: Duration,
) {
    let (out_tx, mut out_rx) =
        mpsc::unbounded_channel::<(Frame, Option<Completion>, Option<CancelTarget>)>();
    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<IoEvent>();
    let retry_active = Arc::new(std::sync::Mutex::new(std::collections::HashSet::<
        CancelTarget,
    >::new()));
    let retry_queued = Arc::new(std::sync::Mutex::new(std::collections::HashSet::<
        CancelTarget,
    >::new()));
    let writer_retry_active = retry_active.clone();
    let writer_retry_queued = retry_queued.clone();
    let writer_transport = transport.clone();
    let writer_events = event_tx.clone();
    let writer_terminal = terminal.clone();
    tokio::spawn(async move {
        while let Some((frame, completion, retry_target)) = out_rx.recv().await {
            if let Some(target) = retry_target {
                writer_retry_queued.lock().unwrap().remove(&target);
                if !writer_retry_active.lock().unwrap().contains(&target) {
                    continue;
                }
            }
            let is_close = matches!(frame, Frame::Close(_));
            let ack_target = match &frame {
                Frame::CancelAcknowledged(target) => Some(*target),
                _ => None,
            };
            let mut result = writer_transport
                .send(frame)
                .await
                .map_err(|e| transport_error(TransportOperation::Send, e));
            if result.is_ok() && is_close {
                result = writer_transport
                    .close()
                    .map_err(|e| transport_error(TransportOperation::Close, e));
            }
            if let Some(done) = completion {
                let _ = done.send(result.clone());
            }
            if let Err(error) = result {
                if is_close {
                    publish_terminal(&writer_terminal, error.clone());
                }
                let _ = writer_events.send(IoEvent::Failed(error));
                return;
            }
            if let Some(target) = ack_target {
                let _ = writer_events.send(IoEvent::AckSent(target));
            }
            if is_close {
                let _ = writer_events.send(IoEvent::LocalClosed);
                return;
            }
        }
    });
    let reader_transport = transport.clone();
    let reader_events = event_tx;
    tokio::spawn(async move {
        loop {
            match reader_transport.receive().await {
                Ok(frame) => {
                    if reader_events.send(IoEvent::Frame(frame)).is_err() {
                        break;
                    }
                }
                Err(error) => {
                    let _ = reader_events.send(IoEvent::Failed(transport_error(
                        TransportOperation::Receive,
                        error,
                    )));
                    break;
                }
            }
        }
    });
    let mut next = 0u16;
    let mut pending: HashMap<u16, ReplyWaiter> = HashMap::new();
    let mut active_incoming: IncomingTable = HashMap::new();
    let mut incoming_generations: HashMap<u16, u64> = HashMap::new();
    let mut next_incoming_generation = 0u64;
    let mut outgoing_streams: HashMap<u16, HashMap<u16, bool>> = HashMap::new();
    let mut outgoing_generations: HashMap<u16, u64> = HashMap::new();
    let mut next_outgoing_generation = 0u64;
    let mut retired_outgoing = std::collections::HashSet::new();
    let mut retired_incoming = std::collections::HashSet::new();
    let mut seen_remote_cancels = std::collections::HashSet::new();
    let mut pending_cancels: HashMap<CancelTarget, Frame> = HashMap::new();
    let mut discard_allowances = std::collections::HashSet::new();
    let mut cancelled_incoming_streams: std::collections::HashSet<CancelTarget> =
        std::collections::HashSet::new();
    let mut completed_outgoing: std::collections::HashSet<u16> = std::collections::HashSet::new();
    let mut completed_cancel_acks = std::collections::HashSet::new();
    let mut remote_cancel_allowance = std::collections::HashSet::new();
    let mut session_cancel_id = 0u16;
    let mut local_barrier: Option<LocalBarrier> = None;
    let mut last_completed_local_session_cancel: Option<u16> = None;
    let mut last_remote_session_cancel: Option<u16> = None;
    let mut pings: HashMap<Option<u16>, Completion> = HashMap::new();
    let mut retry =
        tokio::time::interval_at(tokio::time::Instant::now() + retry_interval, retry_interval);
    retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            command = commands.recv() => match command {
                Some(Command::Start(payload, done)) => {
                    if done.is_closed() { continue; }
                    if local_barrier.is_some() { let _=done.send(Err(Error::SessionCancelling)); continue; }
                    let Some(id) = allocate_id(&mut next, &pending, &retired_outgoing) else { let _=done.send(Err(Error::RequestIdsExhausted)); continue; };
                    let Some(generation) = take_generation(&mut next_outgoing_generation) else { let _=done.send(Err(Error::RequestIdsExhausted)); continue; };
                    completed_outgoing.remove(&id);
                    seen_remote_cancels.retain(|target| !matches!(target, CancelTarget::Request{request_id} | CancelTarget::Stream{request_id,..} if *request_id==id));
                    outgoing_generations.insert(id,generation);
                    let (reply_tx, reply_rx) = watch::channel(None); pending.insert(id, reply_tx); outgoing_streams.insert(id, HashMap::new());
                    if out_tx.send((Frame::Request(RequestFrame { request_id:id, no_reply_or_streams:false, payload }), None, None)).is_err() {
                        let _ = done.send(Err(Error::Closed { frame:None, cause:None }));
                    } else { let _ = done.send(Ok((id, generation, reply_rx))); }
                }
                Some(Command::Notify(payload, done)) => {
                    if done.is_closed() { continue; }
                    if local_barrier.is_some() { let _=done.send(Err(Error::SessionCancelling)); continue; }
                    let Some(id) = allocate_id(&mut next, &pending, &retired_outgoing) else { let _=done.send(Err(Error::RequestIdsExhausted)); continue; };
                    completed_outgoing.remove(&id);
                    seen_remote_cancels.retain(|target| !matches!(target, CancelTarget::Request{request_id} | CancelTarget::Stream{request_id,..} if *request_id==id));
                    let result = out_tx.send((Frame::Request(RequestFrame { request_id:id, no_reply_or_streams:true, payload }), None, None)).map_err(|_| Error::Closed {frame:None,cause:None});
                    let _ = done.send(result);
                }
                Some(Command::Stream(id, generation, chunk, done)) => {
                    if outgoing_generations.get(&id) != Some(&generation) { let _=done.send(Err(Error::InvalidOperation("request is not active"))); continue; }
                    if done.is_closed() { continue; }
                    let Some(streams) = outgoing_streams.get_mut(&id) else { let _=done.send(Err(Error::InvalidOperation("request is not active"))); continue; };
                    let state=streams.get(&chunk.stream_id).copied();
                    if (state.is_none() && !chunk.start) || (state.is_some() && (state != Some(false) || chunk.start)) { let _=done.send(Err(Error::InvalidOperation("invalid stream lifecycle"))); continue; }
                    streams.insert(chunk.stream_id, chunk.end);
                    let frame=Frame::Stream(StreamFrame{request_id:id,stream_id:chunk.stream_id,start:chunk.start,end:chunk.end,payload:chunk.payload});
                    let result=out_tx.send((frame,None,None)).map_err(|_| Error::Closed { frame: None, cause: None });
                    let _=done.send(result);
                }
                Some(Command::Ping(id,done)) => {
                    if done.is_closed() { continue; }
                    if pings.contains_key(&id) { let _=done.send(Err(Error::InvalidOperation("Ping identifier already outstanding"))); continue; }
                    pings.insert(id,done);
                    let _=out_tx.send((Frame::Ping(id),None,None));
                }
                Some(Command::SessionCancel(done)) => {
                    if done.is_closed() { continue; }
                    if let Some((_,waiters))=&mut local_barrier { waiters.push(done); continue; }
                    let target=CancelTarget::Session{cancel_id:session_cancel_id};
                    session_cancel_id=next_session_cancel_id(session_cancel_id);
                    for (id,waiter) in pending.drain() { let _=waiter.send_replace(Some(Err(Error::Cancelled))); retired_outgoing.insert(id); }
                    outgoing_streams.clear(); for (id, (queue,_,finished)) in active_incoming.drain() { retired_incoming.insert(id); queue.close(); let _=finished.send(Some(Err(Error::Cancelled))); }
                    incoming.purge_all();
                    let frame=Frame::Cancel(target); pending_cancels.insert(target,frame.clone()); retry_active.lock().unwrap().insert(target); discard_allowances.insert(target);
                    local_barrier=Some((target,vec![done])); let _=out_tx.send((frame,None,None));
                }
                Some(Command::CancelStream(id,generation,stream_id,done)) => {
                    if done.is_closed() { continue; }
                    if incoming_generations.get(&id) != Some(&generation) { let _=done.send(Err(Error::InvalidOperation("request is not active"))); continue; }
                    if let Some((_,streams,_))=active_incoming.get_mut(&id) {
                        if let Some(state)=streams.get_mut(&stream_id) {
                            let target=CancelTarget::Stream{request_id:id,stream_id};
                            if cancelled_incoming_streams.contains(&target) || pending_cancels.contains_key(&target) { let _=done.send(Ok(())); continue; }
                            cancelled_incoming_streams.insert(target);
                            *state=true;
                            if let Some((queue,_,_))=active_incoming.get(&id) { queue.purge(stream_id); }
                            let frame=Frame::Cancel(target); pending_cancels.insert(target,frame.clone()); retry_active.lock().unwrap().insert(target); discard_allowances.insert(target);
                            let _=out_tx.send((frame,None,None)); let _=done.send(Ok(()));
                        } else { let _=done.send(Err(Error::InvalidOperation("stream is not active"))); }
                    } else { let _=done.send(Err(Error::InvalidOperation("request is not active"))); }
                }
                Some(Command::Cancel(id, generation, done)) => {
                    if done.is_closed() { continue; }
                    if incoming_generations.get(&id) != Some(&generation) { let _=done.send(Err(Error::InvalidOperation("request is not active"))); continue; }
                    if let Some((queue,_,finished))=active_incoming.remove(&id) {
                        retired_incoming.insert(id);
                        queue.close(); let _=finished.send(Some(Err(Error::Cancelled)));
                        let target=CancelTarget::Request{request_id:id};
                        let frame=Frame::Cancel(target);
                        pending_cancels.insert(target,frame.clone()); retry_active.lock().unwrap().insert(target); discard_allowances.insert(target);
                        let _=out_tx.send((frame,None,None));
                        let _=done.send(Ok(()));
                    } else { let _=done.send(Err(Error::InvalidOperation("request is not active"))); }
                }
                Some(Command::DropCancel(id, generation)) => {
                    if incoming_generations.get(&id) == Some(&generation) {
                        if let Some((queue, _, finished)) = active_incoming.remove(&id) {
                            retired_incoming.insert(id);
                            queue.close(); let _ = finished.send(Some(Err(Error::Cancelled)));
                            let target = CancelTarget::Request { request_id: id };
                            let frame = Frame::Cancel(target); pending_cancels.insert(target, frame.clone()); retry_active.lock().unwrap().insert(target); discard_allowances.insert(target);
                            let _ = out_tx.send((frame, None, None));
                        }
                    }
                }
                Some(Command::Reply(id, generation, error, payload, done)) => {
                    if done.is_closed() { continue; }
                    if incoming_generations.get(&id) != Some(&generation) { let _=done.send(Err(Error::InvalidOperation("request is not active"))); continue; }
                    if let Some((_, streams, _)) = active_incoming.get(&id) {
                        if pending_cancels.keys().any(|target| matches!(target,CancelTarget::Stream{request_id,..} if *request_id==id)) { let _=done.send(Err(Error::InvalidOperation("stream cancellation is awaiting acknowledgment"))); continue; }
                        if streams.values().any(|ended| !ended) { let _=done.send(Err(Error::InvalidOperation("associated stream is active"))); continue; }
                    }
                    if let Some((queue,_,finished))=active_incoming.remove(&id) {
                        queue.close(); let _=finished.send(Some(Ok(())));
                        let result=out_tx.send((Frame::Reply(ReplyFrame { request_id:id, error, payload }), None, None)).map_err(|_| Error::Closed { frame: None, cause: None });
                        let _=done.send(result);
                    } else { let _ = done.send(Err(Error::InvalidOperation("request is not active"))); }
                }
                Some(Command::Close(frame, done)) => {
                    if done.is_closed() { continue; }
                    let closed = Error::Closed { frame: Some(frame.clone()), cause: None };
                    for (_, waiter) in pending.drain() { let _ = waiter.send_replace(Some(Err(closed.clone()))); }
                    for (_, (queue, _, finished)) in active_incoming.drain() { queue.close(); let _ = finished.send(Some(Err(closed.clone()))); }
                    for (_, waiter) in pings.drain() { let _ = waiter.send(Err(closed.clone())); }
                    if let Some((_, waiters)) = local_barrier.take() { for waiter in waiters { let _ = waiter.send(Err(closed.clone())); } }
                    outgoing_streams.clear(); pending_cancels.clear(); retry_active.lock().unwrap().clear(); retry_queued.lock().unwrap().clear();
                    publish_terminal(&terminal, closed);
                    let _ = out_tx.send((Frame::Close(frame), Some(done), None));
                    return;
                }
                Some(Command::Abort) | None => {
                    let _ = transport.close(); publish_terminal(&terminal, Error::Closed {frame:None,cause:None}); return;
                }
            },
            _ = retry.tick() => {
                for (target, frame) in &pending_cancels {
                    let mut queued = retry_queued.lock().unwrap();
                    if queued.insert(*target) && out_tx.send((frame.clone(), None, Some(*target))).is_err() { queued.remove(target); }
                }
            }
            event = event_rx.recv() => match event {
                Some(IoEvent::Frame(Frame::Reply(reply))) => {
                    if local_barrier.is_some() { continue; }
                    let request_target=CancelTarget::Request{request_id:reply.request_id};
                    if remote_cancel_allowance.contains(&request_target) { continue; }
                    if let Some(states)=outgoing_streams.get(&reply.request_id) { if states.values().any(|ended| !ended) { terminate(&transport,&terminal,Error::Protocol(crate::ProtocolError{reason:"Reply while Stream active".into()}),&mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; } }
                    if let Some(waiter) = pending.remove(&reply.request_id) { outgoing_streams.remove(&reply.request_id); completed_outgoing.insert(reply.request_id); let _ = waiter.send_replace(Some(Ok(reply))); }
                    else { terminate(&transport, &terminal, Error::Protocol(crate::ProtocolError {reason:"Reply for unknown Request".into()}), &mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; }
                }
                Some(IoEvent::Frame(Frame::Request(request))) => {
                    if local_barrier.is_some() { if !request.no_reply_or_streams { retired_incoming.insert(request.request_id); } continue; }
                    if retired_incoming.contains(&request.request_id) { terminate(&transport,&terminal,Error::Protocol(crate::ProtocolError{reason:"Request ID was retired".into()}),&mut pending,&mut active_incoming,&mut pings,&mut local_barrier); return; }
                    if active_incoming.contains_key(&request.request_id) { terminate(&transport, &terminal, Error::Protocol(crate::ProtocolError {reason:"Request ID already active".into()}), &mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; }
                    completed_cancel_acks.retain(|target| !matches!(target, CancelTarget::Request{request_id} | CancelTarget::Stream{request_id,..} if *request_id==request.request_id));
                    cancelled_incoming_streams.retain(|target| !matches!(target, CancelTarget::Stream{request_id,..} if *request_id==request.request_id));
                    if request.no_reply_or_streams {
                        let (finished_tx, finished_rx)=watch::channel(Some(Ok(()))); drop(finished_tx);
                        let streams=StreamQueue::default(); streams.close();
                        let notification=IncomingRequest { id:request.request_id, generation:0, payload:request.payload, no_reply_or_streams:true, finished:finished_rx, session_tx:command_tx.clone(), streams, terminal:terminal.subscribe(), owner:None };
                        let _=incoming.push(notification);
                        continue;
                    }
                    let stream_queue=StreamQueue::default();
                    let Some(generation) = take_generation(&mut next_incoming_generation) else {
                        terminate(&transport, &terminal, Error::RequestIdsExhausted, &mut pending, &mut active_incoming, &mut pings, &mut local_barrier);
                        return;
                    };
                    incoming_generations.insert(request.request_id,generation);
                    let (finished_tx, finished_rx)=watch::channel(None);
                    active_incoming.insert(request.request_id,(stream_queue.clone(),HashMap::new(),finished_tx));
                    if !incoming.push(IncomingRequest {id:request.request_id, generation, payload:request.payload, no_reply_or_streams:false, finished:finished_rx, session_tx:command_tx.clone(), streams:stream_queue, terminal:terminal.subscribe(), owner:None}) {
                        retired_incoming.insert(request.request_id);
                        if let Some((queue,_,finished))=active_incoming.remove(&request.request_id) { queue.close(); let _=finished.send(Some(Err(Error::Cancelled))); }
                        let target=CancelTarget::Request{request_id:request.request_id};
                        let frame=Frame::Cancel(target); pending_cancels.insert(target,frame.clone()); retry_active.lock().unwrap().insert(target); discard_allowances.insert(target); let _=out_tx.send((frame,None,None));
                    }
                }
                Some(IoEvent::Frame(Frame::Stream(stream))) => {
                    if local_barrier.is_some() { continue; }
                    let request_target=CancelTarget::Request{request_id:stream.request_id};
                    let stream_target=CancelTarget::Stream{request_id:stream.request_id,stream_id:stream.stream_id};
                    if discard_allowances.contains(&request_target) || discard_allowances.contains(&stream_target) { continue; }
                    let Some((tx, states, _))=active_incoming.get_mut(&stream.request_id) else { terminate(&transport,&terminal,Error::Protocol(crate::ProtocolError{reason:"Stream for unknown Request".into()}),&mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; };
                    let prior=states.get(&stream.stream_id).copied();
                    if prior==Some(true) && discard_allowances.contains(&CancelTarget::Stream{request_id:stream.request_id,stream_id:stream.stream_id}) { continue; }
                    if (prior.is_none() && !stream.start) || (prior.is_some() && (prior==Some(true) || stream.start)) { terminate(&transport,&terminal,Error::Protocol(crate::ProtocolError{reason:"invalid Stream lifecycle".into()}),&mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; }
                    states.insert(stream.stream_id,stream.end);
                    tx.push(StreamChunk{stream_id:stream.stream_id,start:stream.start,end:stream.end,payload:stream.payload});
                }
                Some(IoEvent::Frame(Frame::Cancel(target))) => {
                    if let CancelTarget::Session{cancel_id}=target {
                        let expected=last_remote_session_cancel.map_or(0,next_session_cancel_id);
                        if Some(cancel_id)!=last_remote_session_cancel {
                            if cancel_id!=expected { terminate(&transport,&terminal,Error::Protocol(crate::ProtocolError{reason:"unexpected session cancellation ID".into()}),&mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; }
                            last_remote_session_cancel=Some(cancel_id);
                            remote_cancel_allowance.clear();
                            discard_allowances.clear();
                            for (id,waiter) in pending.drain() { let _=waiter.send_replace(Some(Err(Error::Cancelled))); retired_outgoing.insert(id); }
                            outgoing_streams.clear(); for (id, (queue,_,finished)) in active_incoming.drain() { retired_incoming.insert(id); queue.close(); let _=finished.send(Some(Err(Error::Cancelled))); }
                            incoming.purge_all();
                        }
                        let _=out_tx.send((Frame::CancelAcknowledged(target),None,None));
                        continue;
                    }
                    if seen_remote_cancels.insert(target) {
                        if matches!(target, CancelTarget::Request { .. }) { remote_cancel_allowance.insert(target); }
                        match target {
                            CancelTarget::Request{request_id} => {
                                if let Some(waiter)=pending.remove(&request_id) { let _=waiter.send_replace(Some(Err(Error::Cancelled))); }
                                if outgoing_streams.remove(&request_id).is_some() { retired_outgoing.insert(request_id); }
                                else if completed_outgoing.contains(&request_id) || retired_outgoing.contains(&request_id) { remote_cancel_allowance.remove(&target); }
                                else { terminate(&transport,&terminal,Error::Protocol(crate::ProtocolError{reason:"Cancel for unknown Request".into()}),&mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; }
                            }
                            CancelTarget::Stream{request_id,stream_id} => {
                                if let Some(streams)=outgoing_streams.get_mut(&request_id) { if let Some(state)=streams.get_mut(&stream_id) { *state=true; } else { terminate(&transport,&terminal,Error::Protocol(crate::ProtocolError{reason:"Cancel for unknown Stream".into()}),&mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; } }
                                else { terminate(&transport,&terminal,Error::Protocol(crate::ProtocolError{reason:"Cancel for unknown Request".into()}),&mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; }
                            }
                            CancelTarget::Session{..} => {}
                        }
                    }
                    let _=out_tx.send((Frame::CancelAcknowledged(target),None,None));
                }
                Some(IoEvent::Frame(Frame::CancelAcknowledged(target))) => {
                    if pending_cancels.remove(&target).is_some() {
                        retry_active.lock().unwrap().remove(&target); retry_queued.lock().unwrap().remove(&target);
                        discard_allowances.remove(&target);
                        if matches!(target, CancelTarget::Session { .. }) { discard_allowances.clear(); remote_cancel_allowance.clear(); }
                        if let CancelTarget::Session { cancel_id } = target {
                            last_completed_local_session_cancel = Some(cancel_id);
                        } else {
                            completed_cancel_acks.insert(target);
                        }
                        if let Some((local,waiters))=&mut local_barrier {
                            if *local==target { for waiter in waiters.drain(..) { let _=waiter.send(Ok(())); } local_barrier=None; }
                        }
                    } else if match target {
                        CancelTarget::Session { cancel_id } => {
                            last_completed_local_session_cancel != Some(cancel_id)
                        }
                        _ => !completed_cancel_acks.contains(&target),
                    } {
                        terminate(&transport,&terminal,Error::Protocol(crate::ProtocolError{reason:"acknowledgment for unknown Cancel".into()}),&mut pending,&mut active_incoming,&mut pings,&mut local_barrier); return;
                    }
                }
                Some(IoEvent::Frame(Frame::Pong(id))) => {
                    if let Some(waiter)=pings.remove(&id) { let _=waiter.send(Ok(())); }
                    else { terminate(&transport,&terminal,Error::Protocol(crate::ProtocolError{reason:"Pong has no matching Ping".into()}),&mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; }
                }
                Some(IoEvent::Frame(Frame::Ping(id))) => { let _ = out_tx.send((Frame::Pong(id), None, None)); }
                Some(IoEvent::Frame(Frame::Close(frame))) => { terminate(&transport,&terminal,Error::Closed{frame:Some(frame),cause:None},&mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; }
                Some(IoEvent::Failed(error)) => { terminate(&transport,&terminal,error,&mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; }
                Some(IoEvent::AckSent(target)) => { remote_cancel_allowance.remove(&target); }
                Some(IoEvent::LocalClosed) => { publish_terminal(&terminal, Error::Closed{frame:None,cause:None}); return; }
                None => { terminate(&transport,&terminal,Error::Closed{frame:None,cause:None},&mut pending, &mut active_incoming, &mut pings, &mut local_barrier); return; }
            }
        }
    }
}
#[derive(Debug)]
enum IoEvent {
    Frame(Frame),
    Failed(Error),
    LocalClosed,
    AckSent(CancelTarget),
}
fn terminate(
    transport: &Arc<dyn Transport>,
    terminal: &watch::Sender<Option<Error>>,
    error: Error,
    pending: &mut HashMap<u16, ReplyWaiter>,
    incoming: &mut IncomingTable,
    pings: &mut HashMap<Option<u16>, Completion>,
    barrier: &mut Option<LocalBarrier>,
) {
    for (_, waiter) in pending.drain() {
        let _ = waiter.send_replace(Some(Err(error.clone())));
    }
    for (_, (queue, _, finished)) in incoming.drain() {
        queue.close();
        let _ = finished.send(Some(Err(error.clone())));
    }
    for (_, waiter) in pings.drain() {
        let _ = waiter.send(Err(error.clone()));
    }
    if let Some((_, waiters)) = barrier.take() {
        for waiter in waiters {
            let _ = waiter.send(Err(error.clone()));
        }
    }
    publish_terminal(terminal, error);
    let _ = transport.close();
}

fn publish_terminal(terminal: &watch::Sender<Option<Error>>, error: Error) {
    terminal.send_if_modified(|current| {
        if current.is_none() {
            *current = Some(error);
            true
        } else {
            false
        }
    });
}

fn next_session_cancel_id(current: u16) -> u16 {
    current.wrapping_add(1)
}

fn take_generation(next: &mut u64) -> Option<u64> {
    let following = next.checked_add(1)?;
    let generation = *next;
    *next = following;
    Some(generation)
}

#[cfg(test)]
mod sequence_tests {
    use super::{next_session_cancel_id, take_generation};

    #[test]
    fn session_cancel_sequence_wraps_at_u16_boundary() {
        assert_eq!(next_session_cancel_id(0), 1);
        assert_eq!(next_session_cancel_id(u16::MAX), 0);
    }

    #[test]
    fn request_generations_exhaust_instead_of_wrapping() {
        let mut next = u64::MAX - 1;
        assert_eq!(take_generation(&mut next), Some(u64::MAX - 1));
        assert_eq!(take_generation(&mut next), None);
        assert_eq!(next, u64::MAX);
    }
}
