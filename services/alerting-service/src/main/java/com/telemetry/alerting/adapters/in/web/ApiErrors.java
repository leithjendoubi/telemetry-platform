package com.telemetry.alerting.adapters.in.web;

import com.telemetry.alerting.application.AlertNotFoundException;
import com.telemetry.alerting.domain.IllegalTransitionException;
import com.telemetry.alerting.domain.InvalidCommandException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Domain and application errors as RFC 9457 problem details (spec 8.2). */
@RestControllerAdvice
public class ApiErrors {

    @ExceptionHandler(InvalidCommandException.class)
    ProblemDetail invalid(InvalidCommandException e) {
        return problem(HttpStatus.BAD_REQUEST, "Invalid request", e.getMessage());
    }

    @ExceptionHandler(AlertNotFoundException.class)
    ProblemDetail notFound(AlertNotFoundException e) {
        return problem(HttpStatus.NOT_FOUND, "Not found", e.getMessage());
    }

    @ExceptionHandler(IllegalTransitionException.class)
    ProblemDetail conflict(IllegalTransitionException e) {
        return problem(HttpStatus.CONFLICT, "Not allowed in the current state", e.getMessage());
    }

    @ExceptionHandler(ObjectOptimisticLockingFailureException.class)
    ProblemDetail concurrent(ObjectOptimisticLockingFailureException e) {
        return problem(HttpStatus.CONFLICT, "Changed meanwhile", "the alert was changed meanwhile, read it again");
    }

    @ExceptionHandler(AlertStream.TooManyStreamsException.class)
    ProblemDetail tooMany(AlertStream.TooManyStreamsException e) {
        return problem(HttpStatus.TOO_MANY_REQUESTS, "Too many streams", e.getMessage());
    }

    private static ProblemDetail problem(HttpStatus status, String title, String detail) {
        ProblemDetail p = ProblemDetail.forStatusAndDetail(status, detail);
        p.setTitle(title);
        return p;
    }
}
