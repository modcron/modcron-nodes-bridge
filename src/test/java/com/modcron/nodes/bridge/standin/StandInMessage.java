// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import com.modcron.node.Attachment;
import com.modcron.node.ErrorRecord;
import com.modcron.node.Hop;
import com.modcron.node.Message;
import com.modcron.node.PendingReply;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;

/** A message as the stand-in engine makes it: immutable, the {@code with...} copies keep the ids. */
public record StandInMessage(String id, String parentId, String traceId, JsonNode payload,
    Set<String> tags, int priority, Map<String, Attachment> attachments, ErrorRecord error,
    List<Hop> history, Instant arrivedAt, long arrivalSeq) implements Message {

  /** Copies the collections. */
  public StandInMessage {
    tags = Set.copyOf(tags);
    attachments = Collections.unmodifiableMap(new LinkedHashMap<>(attachments));
    history = List.copyOf(history);
  }

  @Override
  public Message withPayload(JsonNode newPayload) {
    return new StandInMessage(id, parentId, traceId, newPayload, tags, priority, attachments,
        error, history, arrivedAt, arrivalSeq);
  }

  @Override
  public Message withValueAt(String path, JsonNode value) {
    throw new UnsupportedOperationException("not in the stand-in");
  }

  @Override
  public JsonNode valueAt(String path) {
    throw new UnsupportedOperationException("not in the stand-in");
  }

  @Override
  public Message withTags(Set<String> newTags) {
    return new StandInMessage(id, parentId, traceId, payload, newTags, priority, attachments,
        error, history, arrivedAt, arrivalSeq);
  }

  @Override
  public Message withPriority(int newPriority) {
    return new StandInMessage(id, parentId, traceId, payload, tags, newPriority, attachments,
        error, history, arrivedAt, arrivalSeq);
  }

  @Override
  public Message withAttachment(String name, String contentType, byte[] bytes) {
    Map<String, Attachment> more = new LinkedHashMap<>(attachments);
    more.put(name, new BytesAttachment(name, contentType, bytes));
    return new StandInMessage(id, parentId, traceId, payload, tags, priority, more, error,
        history, arrivedAt, arrivalSeq);
  }

  /** One made by the working memory is kept as it is, as the engine does; another is copied. */
  @Override
  public Message withAttachment(Attachment attachment) {
    if (!(attachment instanceof BytesAttachment)) {
      return withAttachment(attachment.name(), attachment.contentType(), attachment.copyBytes());
    }
    Map<String, Attachment> more = new LinkedHashMap<>(attachments);
    more.put(attachment.name(), attachment);
    return new StandInMessage(id, parentId, traceId, payload, tags, priority, more, error,
        history, arrivedAt, arrivalSeq);
  }

  @Override
  public Message withoutAttachment(String name) {
    Map<String, Attachment> fewer = new LinkedHashMap<>(attachments);
    fewer.remove(name);
    return new StandInMessage(id, parentId, traceId, payload, tags, priority, fewer, error,
        history, arrivedAt, arrivalSeq);
  }

  @Override
  public Message withReplyHandle(PendingReply reply) {
    throw new UnsupportedOperationException("not in the stand-in");
  }

  @Override
  public Hop previous(int hopsBack) {
    int index = history.size() - hopsBack;
    return index >= 0 && index < history.size() ? history.get(index) : null;
  }

  @Override
  public Hop previousByType(String nodeTypeId) {
    return history.reversed().stream().filter(h -> h.nodeTypeId().equals(nodeTypeId)).findFirst()
        .orElse(null);
  }

  @Override
  public Hop previousByName(String nodeName) {
    return history.reversed().stream().filter(h -> h.nodeName().equals(nodeName)).findFirst()
        .orElse(null);
  }

  /**
   * {@return this message as it enters an inbox}
   *
   * @param at when
   * @param seq its place in the arrival order
   */
  StandInMessage arriving(Instant at, long seq) {
    return new StandInMessage(id, parentId, traceId, payload, tags, priority, attachments, error,
        history, at, seq);
  }

  /**
   * {@return this message with one more hop}
   *
   * @param hop the hop
   */
  StandInMessage withHop(Hop hop) {
    List<Hop> more = new java.util.ArrayList<>(history);
    more.add(hop);
    return new StandInMessage(id, parentId, traceId, payload, tags, priority, attachments, error,
        more, arrivedAt, arrivalSeq);
  }
}
