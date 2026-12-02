package dev.dbos.transact.execution;

import dev.dbos.transact.Constants;
import dev.dbos.transact.database.dao.QueuesDAO;
import dev.dbos.transact.workflow.Queue;
import dev.dbos.transact.workflow.QueueOptions;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

// DBOS's own process-local queues: written to no table, and dequeued whatever listenQueues says.
// Registration closes when the queue service starts.
final class InternalQueues {
  private final LinkedHashMap<String, Queue> registered = new LinkedHashMap<>();
  // Read without the lock by every queue lookup.
  private volatile List<Queue> snapshot;
  private boolean closed;

  InternalQueues() {
    var internal = QueuesDAO.queueFromOptions(Constants.DBOS_INTERNAL_QUEUE, new QueueOptions());
    registered.put(internal.name(), internal);
    snapshot = List.of(internal);
  }

  synchronized Queue register(String name, QueueOptions options) {
    Objects.requireNonNull(name, "name must not be null");
    Objects.requireNonNull(options, "options must not be null");
    var existing = registered.get(name);
    if (existing != null) {
      return existing;
    }
    if (closed) {
      throw new IllegalStateException(
          "Cannot register internal queue %s after queues have started".formatted(name));
    }
    if (name.isBlank()) {
      throw new IllegalArgumentException("Queue name must not be blank");
    }
    var queue = QueuesDAO.queueFromOptions(name, options);
    // The constructor checks no limits, because it is also the read path.
    queue.validateForRegistration();
    registered.put(name, queue);
    snapshot = List.copyOf(registered.values());
    return queue;
  }

  /** Closes registration, and returns every queue in registration order. */
  synchronized List<Queue> close() {
    closed = true;
    return snapshot;
  }

  List<Queue> all() {
    return snapshot;
  }

  Optional<Queue> find(String name) {
    return snapshot.stream().filter(q -> q.name().equals(name)).findFirst();
  }
}
