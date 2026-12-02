package io.spring.streamsource.log;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link LoggerFactory} with Log4j 2.x on the classpath, and no
 * {@code log4j-to-slf4j} bridge.
 */
class Log4jLoggerFactoryTests {

	@Test
	void selectsLog4j() {
		Logger log = LoggerFactory.getLogger(Log4jLoggerFactoryTests.class);
		assertThat(log.getClass().getSimpleName()).isEqualTo("Log4jLog");
	}

	@Test
	void debugDisabledByDefaultConfig() {
		Logger log = LoggerFactory.getLogger(Log4jLoggerFactoryTests.class);
		assertThat(log.isDebugEnabled()).isFalse();
		log.debug("message {}", "arg", new IllegalStateException());
	}

}
