package io.continuum.scheduler;

import io.continuum.core.replication.NotLeaderException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;

/** Turns a failed command into an HTTP error. The client can send the request again after each of them. */
@RestControllerAdvice
public class CommandErrorHandler {

    /** @param leaderId the node to try next, or null if this node does not know it */
    public record CommandError(String error, String leaderId) {}

    @ExceptionHandler(CompletionException.class)
    public ResponseEntity<CommandError> handle(CompletionException failure) {
        return switch (failure.getCause()) {
            case NotLeaderException e -> error(HttpStatus.SERVICE_UNAVAILABLE, "NOT_LEADER", e.leaderId().orElse(null));
            case TimeoutException e -> error(HttpStatus.GATEWAY_TIMEOUT, "TIMEOUT", null);
            case null, default -> error(HttpStatus.SERVICE_UNAVAILABLE, "COMMAND_FAILED", null);
        };
    }

    private static ResponseEntity<CommandError> error(HttpStatus status, String error, String leaderId) {
        return ResponseEntity.status(status).body(new CommandError(error, leaderId));
    }
}
