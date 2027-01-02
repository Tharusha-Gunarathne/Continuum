package io.continuum.scheduler;

import io.continuum.core.replication.CommandRunner;
import io.continuum.core.replication.Job;
import io.continuum.core.replication.JobHistoryEntry;
import io.continuum.core.replication.JobStateMachine;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

/**
 * Reads are strong by default and only the leader answers them. With {@code ?consistency=stale} each node
 * answers from its own state, which can be old.
 */
@RestController
@RequestMapping("/api/v1/jobs")
@ConditionalOnProperty(name = "continuum.replication.enabled", havingValue = "true")
public class JobQueryController {

    private static final int MAX_LIMIT = 1_000;

    private final CommandRunner commands;
    private final JobStateMachine stateMachine;

    public JobQueryController(CommandRunner commands, JobStateMachine stateMachine) {
        this.commands = commands;
        this.stateMachine = stateMachine;
    }

    /** @param lastApplied the data contains at least the log entries up to this index */
    public record JobList(String consistency, long lastApplied, List<Job> jobs) {}

    /** @param lastApplied the data contains at least the log entries up to this index */
    public record JobHistory(String consistency, long lastApplied, String jobId, List<JobHistoryEntry> events) {}

    @GetMapping
    public JobList list(@RequestParam(defaultValue = "strong") String consistency,
                        @RequestParam(defaultValue = "100") int limit) {
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "limit must be from 1 to " + MAX_LIMIT);
        }
        prepareRead(consistency);
        long lastApplied = stateMachine.lastApplied();
        return new JobList(consistency, lastApplied, stateMachine.newestJobs(limit));
    }

    @GetMapping("/{jobId}/history")
    public JobHistory history(@PathVariable String jobId,
                              @RequestParam(defaultValue = "strong") String consistency) {
        prepareRead(consistency);
        long lastApplied = stateMachine.lastApplied();
        List<JobHistoryEntry> events = stateMachine.history(jobId);
        if (events.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "no job " + jobId);
        }
        return new JobHistory(consistency, lastApplied, jobId, events);
    }

    private void prepareRead(String consistency) {
        switch (consistency) {
            case "strong" -> commands.readBarrier().join();
            case "stale" -> { }
            default -> throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST, "consistency must be strong or stale");
        }
    }
}
