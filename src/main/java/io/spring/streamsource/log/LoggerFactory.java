package io.spring.streamsource.log;

import java.util.Optional;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.LogRecord;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.spi.ExtendedLogger;
import org.apache.logging.log4j.spi.LoggerContext;
import org.apache.logging.slf4j.SLF4JProvider;
import org.jspecify.annotations.Nullable;
import org.slf4j.helpers.MessageFormatter;
import org.slf4j.spi.LocationAwareLogger;

/**
 * Factory for {@link Logger} instances that delegate to Log4j 2.x, SLF4J, or
 * {@code java.util.logging}, in that order of preference.
 *
 * <p>If the Log4j 2.x API is bridged to SLF4J through {@code log4j-to-slf4j},
 * SLF4J is used directly in order to skip a bridge.
 */
public final class LoggerFactory {

	private static final Function<String, Logger> instanceFactory = initInstanceFactory();


	private LoggerFactory() {
	}


	/**
	 * Return a {@link Logger} named after the given class.
	 * @param type the class to derive the name from
	 */
	public static Logger getLogger(Class<?> type) {
		return getLogger(type.getName());
	}

	/**
	 * Return a {@link Logger} with the given name.
	 * @param name the logger name
	 */
	public static Logger getLogger(String name) {
		return instanceFactory.apply(name);
	}


	private static Function<String, Logger> initInstanceFactory() {
		if (isLog4jPresent()) {
			// With log4j-to-slf4j, go to SLF4J directly
			return (isLog4jToSlf4jPresent() && isSlf4jPresent() ? Slf4jLog::create : Log4jLog::new);
		}
		return (isSlf4jPresent() ? Slf4jLog::create : JavaUtilLog::new);
	}

	private static boolean isLog4jPresent() {
		try {
			return (ExtendedLogger.class != null);
		}
		catch (LinkageError ex) {
			return false;
		}
	}

	private static boolean isLog4jToSlf4jPresent() {
		try {
			return (SLF4JProvider.class != null);
		}
		catch (LinkageError ex) {
			return false;
		}
	}

	private static boolean isSlf4jPresent() {
		try {
			return (LocationAwareLogger.class != null);
		}
		catch (LinkageError ex) {
			return false;
		}
	}


	/**
	 * {@link Logger} for the Log4j 2.x API, with location awareness.
	 */
	private static final class Log4jLog implements Logger {

		private static final String FQCN = Log4jLog.class.getName();

		private static final LoggerContext loggerContext =
				LogManager.getContext(Log4jLog.class.getClassLoader(), false);

		private final ExtendedLogger logger;

		Log4jLog(String name) {
			this.logger = loggerContext.getLogger(name);
		}

		@Override
		public boolean isDebugEnabled() {
			return this.logger.isDebugEnabled();
		}

		@Override
		public void debug(String message) {
			this.logger.logIfEnabled(FQCN, org.apache.logging.log4j.Level.DEBUG, null, message);
		}

		@Override
		public void debug(String message, @Nullable Object arg) {
			this.logger.logIfEnabled(FQCN, org.apache.logging.log4j.Level.DEBUG, null, message, arg);
		}

		@Override
		public void debug(String message, @Nullable Object arg1, @Nullable Object arg2) {
			this.logger.logIfEnabled(FQCN, org.apache.logging.log4j.Level.DEBUG, null, message, arg1, arg2);
		}
	}


	/**
	 * {@link Logger} for SLF4J without location awareness, used if the provider's
	 * logger is not a {@link LocationAwareLogger}.
	 */
	private static final class Slf4jLog implements Logger {

		private final org.slf4j.Logger logger;

		private Slf4jLog(org.slf4j.Logger logger) {
			this.logger = logger;
		}

		static Logger create(String name) {
			org.slf4j.Logger logger = org.slf4j.LoggerFactory.getLogger(name);
			return (logger instanceof LocationAwareLogger locationAwareLogger ?
					new Slf4jLocationAwareLog(locationAwareLogger) : new Slf4jLog(logger));
		}

		@Override
		public boolean isDebugEnabled() {
			return this.logger.isDebugEnabled();
		}

		@Override
		public void debug(String message) {
			this.logger.debug(message);
		}

		@Override
		public void debug(String message, @Nullable Object arg) {
			// SLF4J treats a single argument as the exception only through the Throwable overload
			if (arg instanceof Throwable ex) {
				this.logger.debug(message, ex);
			}
			else {
				this.logger.debug(message, arg);
			}
		}

		@Override
		public void debug(String message, @Nullable Object arg1, @Nullable Object arg2) {
			this.logger.debug(message, arg1, arg2);
		}
	}


	/**
	 * {@link Logger} for SLF4J with location awareness.
	 */
	private static final class Slf4jLocationAwareLog implements Logger {

		private static final String FQCN = Slf4jLocationAwareLog.class.getName();

		private final LocationAwareLogger logger;

		Slf4jLocationAwareLog(LocationAwareLogger logger) {
			this.logger = logger;
		}

		@Override
		public boolean isDebugEnabled() {
			return this.logger.isDebugEnabled();
		}

		@Override
		public void debug(String message) {
			if (this.logger.isDebugEnabled()) {
				this.logger.log(null, FQCN, LocationAwareLogger.DEBUG_INT, message, null, null);
			}
		}

		@Override
		public void debug(String message, @Nullable Object arg) {
			if (this.logger.isDebugEnabled()) {
				log(message, new @Nullable Object[] {arg});
			}
		}

		@Override
		public void debug(String message, @Nullable Object arg1, @Nullable Object arg2) {
			if (this.logger.isDebugEnabled()) {
				log(message, new @Nullable Object[] {arg1, arg2});
			}
		}

		private void log(String message, @Nullable Object[] args) {
			// Extract the trailing Throwable as SLF4J itself does,
			// since not every provider does that for LocationAwareLogger
			Throwable ex = MessageFormatter.getThrowableCandidate(args);
			@Nullable Object[] params = (ex != null ? MessageFormatter.trimmedCopy(args) : args);
			this.logger.log(null, FQCN, LocationAwareLogger.DEBUG_INT, message, params, ex);
		}
	}


	/**
	 * {@link Logger} for {@code java.util.logging}, with debug mapped to
	 * {@link Level#FINE}, and the caller set as the source of the record.
	 */
	private static final class JavaUtilLog implements Logger {

		private static final String CLASS_NAME = JavaUtilLog.class.getName();

		private static final String PLACEHOLDER = "{}";

		private static final @Nullable Object[] NO_ARGS = new @Nullable Object[0];

		private static final StackWalker stackWalker = StackWalker.getInstance();

		private final java.util.logging.Logger logger;

		JavaUtilLog(String name) {
			this.logger = java.util.logging.Logger.getLogger(name);
		}

		@Override
		public boolean isDebugEnabled() {
			return this.logger.isLoggable(Level.FINE);
		}

		@Override
		public void debug(String message) {
			if (isDebugEnabled()) {
				log(message, NO_ARGS);
			}
		}

		@Override
		public void debug(String message, @Nullable Object arg) {
			if (isDebugEnabled()) {
				log(message, new @Nullable Object[] {arg});
			}
		}

		@Override
		public void debug(String message, @Nullable Object arg1, @Nullable Object arg2) {
			if (isDebugEnabled()) {
				log(message, new @Nullable Object[] {arg1, arg2});
			}
		}

		private void log(String message, @Nullable Object[] args) {
			StringBuilder sb = new StringBuilder(message.length() + 16 * args.length);
			int argIndex = 0;
			int start = 0;
			int index = message.indexOf(PLACEHOLDER);
			while (index != -1 && argIndex < args.length) {
				sb.append(message, start, index).append(args[argIndex++]);
				start = index + PLACEHOLDER.length();
				index = message.indexOf(PLACEHOLDER, start);
			}
			sb.append(message, start, message.length());

			LogRecord record = new LogRecord(Level.FINE, sb.toString());
			record.setLoggerName(this.logger.getName());
			if (argIndex < args.length && args[args.length - 1] instanceof Throwable ex) {
				record.setThrown(ex);
			}
			Optional<StackWalker.StackFrame> caller = stackWalker.walk(frames ->
					frames.dropWhile(frame -> frame.getClassName().equals(CLASS_NAME)).findFirst());
			if (caller.isPresent()) {
				record.setSourceClassName(caller.get().getClassName());
				record.setSourceMethodName(caller.get().getMethodName());
			}
			this.logger.log(record);
		}
	}

}
