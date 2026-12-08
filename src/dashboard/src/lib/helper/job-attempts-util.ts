import { JobStatus as ApiJobStatus } from "$lib/api/enums";

// MaxNumberOfRetries counts the retries after the first run, so a job runs at most
// MaxNumberOfRetries + 1 times, and one that fails every time ends with
// NumberOfFailures = MaxNumberOfRetries + 1 (e.g. 3 failures for 2 retries).
// Compare failures against attempts, not retries, or a fully failed job reads "3/2".
export class JobAttemptsUtil {
    static maxAttempts(maxNumberOfRetries: number | null | undefined): number | null {
        return typeof maxNumberOfRetries === "number" ? maxNumberOfRetries + 1 : null;
    }

    // True while a failed job is waiting for its next attempt.
    static isRetryPending(
        status: number | null | undefined,
        numberOfFailures: number | null | undefined,
        maxNumberOfRetries: number | null | undefined
    ): boolean {
        if (typeof numberOfFailures !== "number" || typeof maxNumberOfRetries !== "number") return false;
        if (numberOfFailures <= 0 || numberOfFailures > maxNumberOfRetries) return false;

        return status !== ApiJobStatus.Succeeded
            && status !== ApiJobStatus.Failed
            && status !== ApiJobStatus.Cancelled
            && status !== ApiJobStatus.Aborted;
    }
}
