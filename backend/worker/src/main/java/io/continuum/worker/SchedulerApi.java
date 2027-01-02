package io.continuum.worker;

import io.continuum.protocol.v1.ClaimJobRequest;
import io.continuum.protocol.v1.ClaimJobResponse;
import io.continuum.protocol.v1.CompleteJobRequest;
import io.continuum.protocol.v1.CompleteJobResponse;
import io.continuum.protocol.v1.FailJobRequest;
import io.continuum.protocol.v1.FailJobResponse;
import io.continuum.protocol.v1.HeartbeatRequest;
import io.continuum.protocol.v1.HeartbeatResponse;

/** The calls that a worker makes to one scheduler. Tests use a fake one. */
public interface SchedulerApi {

    ClaimJobResponse claim(ClaimJobRequest request);

    CompleteJobResponse complete(CompleteJobRequest request);

    FailJobResponse fail(FailJobRequest request);

    HeartbeatResponse heartbeat(HeartbeatRequest request);
}
