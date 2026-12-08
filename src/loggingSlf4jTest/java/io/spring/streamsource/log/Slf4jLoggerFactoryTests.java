package io.spring.streamsource.log;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link LoggerFactory} with SLF4J and Logback on the classpath.
 */
class Slf4jLoggerFactoryTests {

	private static final String NAME = Slf4jLoggerFactoryTests.class.getName();

	private final ch.qos.logback.classic.Logger logbackLogger =
			(ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(NAME);

	// Logback computes caller data lazily: compute it before the logging call returns
	private final ListAppender<ILoggingEvent> appender = new ListAppender<>() {

		@Override
		protected void append(ILoggingEvent event) {
			event.getCallerData();
			super.append(event);
		}
	};

	private final Logger log = LoggerFactory.getLogger(Slf4jLoggerFactoryTests.class);


	@BeforeEach
	void setUp() {
		this.appender.start();
		this.logbackLogger.addAppender(this.appender);
		this.logbackLogger.setLevel(Level.DEBUG);
	}

	@AfterEach
	void tearDown() {
		this.logbackLogger.detachAppender(this.appender);
		this.logbackLogger.setLevel(null);
	}


	@Test
	void selectsSlf4j() {
		assertThat(this.log.getClass().getSimpleName()).isEqualTo("Slf4jLocationAwareLog");
	}

	@Test
	void isDebugEnabled() {
		assertThat(this.log.isDebugEnabled()).isTrue();
		this.logbackLogger.setLevel(Level.INFO);
		assertThat(this.log.isDebugEnabled()).isFalse();
	}

	@Test
	void message() {
		this.log.debug("message");
		ILoggingEvent event = singleEvent();
		assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
		assertThat(event.getFormattedMessage()).isEqualTo("message");
		assertThat(event.getThrowableProxy()).isNull();
	}

	@Test
	void placeholders() {
		this.log.debug("{} and {}", "first", 2);
		assertThat(singleEvent().getFormattedMessage()).isEqualTo("first and 2");
	}

	@Test
	void trailingThrowable() {
		this.log.debug("failed {}", "item", new IllegalStateException("failure"));
		ILoggingEvent event = singleEvent();
		assertThat(event.getFormattedMessage()).isEqualTo("failed item");
		assertThat(event.getThrowableProxy()).isNotNull();
		assertThat(event.getThrowableProxy().getClassName()).isEqualTo(IllegalStateException.class.getName());
	}

	@Test
	void throwableOnly() {
		this.log.debug("failed", new IllegalStateException("failure"));
		ILoggingEvent event = singleEvent();
		assertThat(event.getFormattedMessage()).isEqualTo("failed");
		assertThat(event.getThrowableProxy()).isNotNull();
	}

	@Test
	void callerLocation() {
		this.log.debug("message");
		StackTraceElement caller = singleEvent().getCallerData()[0];
		assertThat(caller.getClassName()).isEqualTo(NAME);
		assertThat(caller.getMethodName()).isEqualTo("callerLocation");
	}

	private ILoggingEvent singleEvent() {
		assertThat(this.appender.list).hasSize(1);
		return this.appender.list.get(0);
	}

}
