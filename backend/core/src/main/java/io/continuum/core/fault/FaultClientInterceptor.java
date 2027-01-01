package io.continuum.core.fault;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;

public class FaultClientInterceptor implements ClientInterceptor {

    private final FaultFilter faultFilter;
    private final String peerId;

    public FaultClientInterceptor(FaultFilter faultFilter, String peerId) {
        this.faultFilter = faultFilter;
        this.peerId = peerId;
    }

    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
            MethodDescriptor<ReqT, RespT> method,
            CallOptions callOptions,
            Channel next) {

        if (faultFilter.isBlocked(peerId)) {
            return new ClientCall<>() {

                @Override
                public void start(Listener<RespT> listener, Metadata headers) {
                    listener.onClose(
                            Status.UNAVAILABLE.withDescription(
                                    "blocked by FaultFilter"
                            ),
                            new Metadata()
                    );
                }

                @Override
                public void request(int numMessages) {}

                @Override
                public void cancel(String message, Throwable cause) {}

                @Override
                public void halfClose() {}

                @Override
                public void sendMessage(ReqT message) {}
            };
        }

        return next.newCall(method, callOptions);
    }
}