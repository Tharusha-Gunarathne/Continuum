package io.continuum.worker;

/** One kind of work. The same payload always gives the same result. */
public interface Task {

    /** @param attempt the attempt number from the claim, starting at 1 */
    String run(String payload, long attempt) throws Exception;
}
