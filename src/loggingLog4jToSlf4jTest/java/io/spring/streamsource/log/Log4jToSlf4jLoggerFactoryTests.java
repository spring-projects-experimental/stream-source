package io.spring.streamsource.log;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link LoggerFactory} with the Log4j 2.x API bridged to SLF4J
 * through {@code log4j-to-slf4j}, and Logback as the SLF4J provider.
 */
class Log4jToSlf4jLoggerFactoryTests {

	@Test
	void selectsSlf4jOverBridgedLog4j() {
		Logger log = LoggerFactory.getLogger(Log4jToSlf4jLoggerFactoryTests.class);
		assertThat(log.getClass().getSimpleName()).isEqualTo("Slf4jLocationAwareLog");
	}

	@Test
	void callerLocation() {
		String name = Log4jToSlf4jLoggerFactoryTests.class.getName();
		ch.qos.logback.classic.Logger logbackLogger =
			(ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(name);
		ListAppender<ILoggingEvent> appender = new ListAppender<>() {

			@Override
			protected void append(ILoggingEvent event) {
				event.getCallerData(); // Logback computes caller data lazily
				super.append(event);
			}
		};
		appender.start();
		logbackLogger.addAppender(appender);
		logbackLogger.setLevel(Level.DEBUG);
		try {
			LoggerFactory.getLogger(name).debug("message {}", "arg");
			assertThat(appender.list).singleElement().satisfies(event -> {
				assertThat(event.getFormattedMessage()).isEqualTo("message arg");
				assertThat(event.getCallerData()[0].getClassName()).isEqualTo(name);
			});
		}
		finally {
			logbackLogger.detachAppender(appender);
			logbackLogger.setLevel(null);
		}
	}

}
