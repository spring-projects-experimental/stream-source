package io.spring.streamsource.log;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link LoggerFactory} with no logging library on the classpath,
 * falling back to {@code java.util.logging}.
 */
class JavaUtilLoggerFactoryTests {

	private static final String NAME = JavaUtilLoggerFactoryTests.class.getName();

	// Strong reference, since java.util.logging only holds loggers weakly
	private final java.util.logging.Logger julLogger = java.util.logging.Logger.getLogger(NAME);

	private final List<LogRecord> records = new CopyOnWriteArrayList<>();

	private final Handler handler = new Handler() {

		@Override
		public void publish(LogRecord record) {
			JavaUtilLoggerFactoryTests.this.records.add(record);
		}

		@Override
		public void flush() {
		}

		@Override
		public void close() {
		}
	};

	private final Logger log = LoggerFactory.getLogger(JavaUtilLoggerFactoryTests.class);


	@BeforeEach
	void setUp() {
		this.julLogger.setLevel(Level.FINE);
		this.julLogger.setUseParentHandlers(false);
		this.julLogger.addHandler(this.handler);
	}

	@AfterEach
	void tearDown() {
		this.julLogger.removeHandler(this.handler);
		this.julLogger.setUseParentHandlers(true);
		this.julLogger.setLevel(null);
	}


	@Test
	void selectsJavaUtilLogging() {
		assertThat(this.log.getClass().getSimpleName()).isEqualTo("JavaUtilLog");
	}

	@Test
	void isDebugEnabled() {
		assertThat(this.log.isDebugEnabled()).isTrue();
		this.julLogger.setLevel(Level.INFO);
		assertThat(this.log.isDebugEnabled()).isFalse();
	}

	@Test
	void debugDisabled() {
		this.julLogger.setLevel(Level.INFO);
		this.log.debug("message {}", "arg");
		assertThat(this.records).isEmpty();
	}

	@Test
	void message() {
		this.log.debug("message");
		LogRecord record = singleRecord();
		assertThat(record.getLevel()).isEqualTo(Level.FINE);
		assertThat(record.getMessage()).isEqualTo("message");
		assertThat(record.getLoggerName()).isEqualTo(NAME);
		assertThat(record.getThrown()).isNull();
	}

	@Test
	void placeholders() {
		this.log.debug("{} and {}", "first", 2);
		assertThat(singleRecord().getMessage()).isEqualTo("first and 2");
	}

	@Test
	void fewerArgsThanPlaceholders() {
		this.log.debug("{} and {}", "first");
		assertThat(singleRecord().getMessage()).isEqualTo("first and {}");
	}

	@Test
	void moreArgsThanPlaceholders() {
		this.log.debug("message", "extra");
		assertThat(singleRecord().getMessage()).isEqualTo("message");
	}

	@Test
	void nullArg() {
		this.log.debug("value {}", null);
		assertThat(singleRecord().getMessage()).isEqualTo("value null");
	}

	@Test
	void trailingThrowable() {
		IllegalStateException ex = new IllegalStateException("failure");
		this.log.debug("failed {}", "item", ex);
		LogRecord record = singleRecord();
		assertThat(record.getMessage()).isEqualTo("failed item");
		assertThat(record.getThrown()).isSameAs(ex);
	}

	@Test
	void throwableOnly() {
		IllegalStateException ex = new IllegalStateException("failure");
		this.log.debug("failed", ex);
		LogRecord record = singleRecord();
		assertThat(record.getMessage()).isEqualTo("failed");
		assertThat(record.getThrown()).isSameAs(ex);
	}

	@Test
	void throwableConsumedByPlaceholder() {
		IllegalStateException ex = new IllegalStateException("failure");
		this.log.debug("failed {}", ex);
		LogRecord record = singleRecord();
		assertThat(record.getMessage()).isEqualTo("failed " + ex);
		assertThat(record.getThrown()).isNull();
	}

	@Test
	void callerLocation() {
		this.log.debug("message");
		LogRecord record = singleRecord();
		assertThat(record.getSourceClassName()).isEqualTo(NAME);
		assertThat(record.getSourceMethodName()).isEqualTo("callerLocation");
	}

	private LogRecord singleRecord() {
		assertThat(this.records).hasSize(1);
		return this.records.get(0);
	}

}
