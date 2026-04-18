import time
import functools
from typing import Callable, Any
from .emitter import ObservabilityEmitter

def observe_stage(stage_name: str, emitter: ObservabilityEmitter):
    """
    Decorator to wrap execution logic to provide attendance events,
    latency metrics, and handle failure recording without breaking flow.
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(trace_id: str, *args, **kwargs) -> Any:
            # Emit STARTED attendance
            emitter.emit_attendance(
                trace_id=trace_id,
                stage=stage_name,
                status="STARTED",
                metadata={"args_count": len(args), "kwargs_keys": list(kwargs.keys())}
            )
            
            start_time = time.time()
            try:
                # Execute original function (never mutate data here)
                result = func(trace_id, *args, **kwargs)
                
                # Calculate latency
                latency_ms = (time.time() - start_time) * 1000
                
                # Emit COMPLETED attendance
                emitter.emit_attendance(
                    trace_id=trace_id,
                    stage=stage_name,
                    status="COMPLETED"
                )
                
                # Emit latency metric
                emitter.emit_metric(
                    trace_id=trace_id,
                    metric_name="latency",
                    metric_value=latency_ms,
                    unit="ms",
                    labels={"stage": stage_name}
                )
                
                return result
                
            except Exception as e:
                # Calculate latency even on failure
                latency_ms = (time.time() - start_time) * 1000
                
                emitter.emit_attendance(
                    trace_id=trace_id,
                    stage=stage_name,
                    status="FAILED"
                )
                
                emitter.emit_failure(
                    trace_id=trace_id,
                    error_code="EXECUTION_ERROR",
                    error_message=str(e),
                    recoverable=False,
                    context={"stage": stage_name},
                    exc_info=True
                )
                
                emitter.emit_metric(
                    trace_id=trace_id,
                    metric_name="failure_count",
                    metric_value=1,
                    unit="count",
                    labels={"stage": stage_name, "error": str(e)}
                )
                
                # Observability layer must NEVER block or swallow unless specifically designed.
                # However, observability contract means we shouldn't change the actual outcome. 
                # Meaning if the function threw, it should STILL throw.
                raise
        return wrapper
    return decorator
