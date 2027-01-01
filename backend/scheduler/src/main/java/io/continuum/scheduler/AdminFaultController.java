package io.continuum.scheduler;

import io.continuum.core.fault.FaultFilter;
import org.springframework.web.bind.annotation.*;

import java.util.Set;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

@RestController
@RequestMapping("/admin/faults")
@ConditionalOnProperty(
        name = "continuum.faults.enabled",
        havingValue = "true"
)
public class AdminFaultController {

    private final FaultFilter faultFilter;

    public AdminFaultController(FaultFilter faultFilter) {
        this.faultFilter = faultFilter;
    }

    @PostMapping("/partition")
    public void partition(@RequestBody PartitionRequest request) {
        faultFilter.block(Set.copyOf(request.blockedPeers()));
    }

    @PostMapping("/heal")
    public void heal() {
        faultFilter.heal();
    }

    @GetMapping
    public Set<String> getBlockedPeers() {
        return faultFilter.getBlockedPeers();
    }

    public record PartitionRequest(Set<String> blockedPeers) {}
}