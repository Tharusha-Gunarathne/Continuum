package io.continuum.worker;

import io.continuum.protocol.v1.ReplyStatus;

import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/** Sends a call to the leader. Follows the leader hint and tries each scheduler at most once. */
public class LeaderCaller {

    private final Map<String, SchedulerApi> schedulers;
    private volatile String lastLeader;

    /** @param schedulers address to connection, in the order to try them */
    public LeaderCaller(Map<String, SchedulerApi> schedulers) {
        this.schedulers = schedulers;
    }

    /** @return the leader's reply, or empty if no leader answered */
    public <R> Optional<R> call(Function<SchedulerApi, R> request,
                                Function<R, ReplyStatus> status,
                                Function<R, String> leaderHint) {
        Set<String> untried = new LinkedHashSet<>(schedulers.keySet());
        String target = lastLeader != null ? lastLeader : untried.iterator().next();

        while (target != null) {
            untried.remove(target);
            String hint = "";
            try {
                R reply = request.apply(schedulers.get(target));
                if (status.apply(reply) != ReplyStatus.NOT_LEADER) {
                    lastLeader = target;
                    return Optional.of(reply);
                }
                hint = leaderHint.apply(reply);
            } catch (RuntimeException e) {
                System.out.println("Call to " + target + " failed: " + e.getMessage());
            }
            target = next(hint, untried);
        }

        lastLeader = null;
        return Optional.empty();
    }

    // The hint is a node ID, such as node-2. It matches an address such as node-2:9090.
    private static String next(String hint, Set<String> untried) {
        return untried.stream()
                .filter(address -> address.equals(hint) || address.startsWith(hint + ":"))
                .findFirst()
                .orElse(untried.isEmpty() ? null : untried.iterator().next());
    }
}
