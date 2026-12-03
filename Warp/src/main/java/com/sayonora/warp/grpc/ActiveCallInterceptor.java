package com.sayonora.warp.grpc;

import com.sayonora.warp.core.ActiveCalls;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;

final class ActiveCallInterceptor implements ServerInterceptor {

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        ActiveCalls.acquire();
        ServerCall.Listener<ReqT> listener = next.startCall(call, headers);
        return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(listener) {
            private boolean released;

            @Override
            public void onComplete() {
                releaseOnce();
                super.onComplete();
            }

            @Override
            public void onCancel() {
                releaseOnce();
                super.onCancel();
            }

            private void releaseOnce() {
                if (!released) {
                    released = true;
                    ActiveCalls.release();
                }
            }
        };
    }
}
