package io.spring.streamsource.log;

import org.jspecify.annotations.Nullable;

/**
 * Minimal logging facade, obtained from {@link LoggerFactory}.
 *
 * <p>Messages use {@code {}} placeholders that are replaced with the
 * arguments in order. A trailing {@link Throwable} argument that is not
 * consumed by a placeholder is logged as the exception. Do not use a
 * placeholder for a trailing {@code Throwable}, since backends differ in how
 * they treat that case.
 */
public interface Logger {

	/**
	 * Whether debug logging is enabled.
	 */
	boolean isDebugEnabled();

	/**
	 * Log a message at debug level.
	 * @param message the message
	 */
	void debug(String message);

	/**
	 * Log a message with one argument at debug level.
	 * @param message the message with {@code {}} placeholders
	 * @param arg the argument, or a trailing {@code Throwable}
	 */
	void debug(String message, @Nullable Object arg);

	/**
	 * Log a message with two arguments at debug level.
	 * @param message the message with {@code {}} placeholders
	 * @param arg1 the first argument
	 * @param arg2 the second argument, or a trailing {@code Throwable}
	 */
	void debug(String message, @Nullable Object arg1, @Nullable Object arg2);

}
