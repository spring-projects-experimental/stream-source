/**
 * Minimal logging facade for internal use by stream-source, with no fixed
 * logging dependency.
 *
 * <p>{@link io.spring.streamsource.log.LoggerFactory} detects Log4j 2.x or SLF4J
 * on the classpath, and otherwise falls back to {@code java.util.logging}.
 * Application code should use its logging API of choice directly.
 */
@NullMarked
package io.spring.streamsource.log;

import org.jspecify.annotations.NullMarked;
