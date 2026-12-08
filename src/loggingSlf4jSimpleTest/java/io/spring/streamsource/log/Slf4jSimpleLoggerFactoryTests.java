package io.spring.streamsource.log;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link LoggerFactory} with SLF4J and {@code slf4j-simple}, whose
 * loggers are not location-aware. See {@code simplelogger.properties}.
 */
class Slf4jSimpleLoggerFactoryTests {

	private static final String NAME = Slf4jSimpleLoggerFactoryTests.class.getName();

	private static final String LS = System.lineSeparator();

	private final ByteArrayOutputStream output = new ByteArrayOutputStream();

	private final PrintStream originalErr = System.err;

	private final Logger logger = LoggerFactory.getLogger(Slf4jSimpleLoggerFactoryTests.class);


	@BeforeEach
	void setUp() {
		// SimpleLogger writes to the current System.err
		System.setErr(new PrintStream(this.output, true, StandardCharsets.UTF_8));
	}

	@AfterEach
	void tearDown() {
		System.setErr(this.originalErr);
	}


	@Test
	void selectsSlf4j() {
		assertThat(this.logger.getClass().getSimpleName()).isEqualTo("Slf4jLog");
	}

	@Test
	void isDebugEnabled() {
		assertThat(this.logger.isDebugEnabled()).isTrue();
		assertThat(LoggerFactory.getLogger("disabled").isDebugEnabled()).isFalse();
	}

	@Test
	void message() {
		this.logger.debug("message");
		assertThat(output()).isEqualTo("DEBUG " + NAME + " - message" + LS);
	}

	@Test
	void placeholders() {
		this.logger.debug("{} and {}", "first", 2);
		assertThat(output()).isEqualTo("DEBUG " + NAME + " - first and 2" + LS);
	}

	@Test
	void trailingThrowable() {
		this.logger.debug("failed {}", "item", new IllegalStateException("failure"));
		assertThat(output()).startsWith("DEBUG " + NAME + " - failed item" + LS +
				IllegalStateException.class.getName() + ": failure");
	}

	@Test
	void throwableOnly() {
		this.logger.debug("failed", new IllegalStateException("failure"));
		assertThat(output()).startsWith("DEBUG " + NAME + " - failed" + LS +
				IllegalStateException.class.getName() + ": failure");
	}

	private String output() {
		return this.output.toString(StandardCharsets.UTF_8);
	}

}
