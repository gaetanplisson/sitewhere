/**
 * Copyright © 2014-2021 The SiteWhere Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.sitewhere.event.influxwrite;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.influxdb.dto.Query;
import org.influxdb.dto.QueryResult;
import org.joda.time.format.ISODateTimeFormat;

import com.sitewhere.event.persistence.influxdb.InfluxDbDeviceAlert;
import com.sitewhere.event.persistence.influxdb.InfluxDbDeviceCommandInvocation;
import com.sitewhere.event.persistence.influxdb.InfluxDbDeviceCommandResponse;
import com.sitewhere.event.persistence.influxdb.InfluxDbDeviceEvent;
import com.sitewhere.event.persistence.influxdb.InfluxDbDeviceLocation;
import com.sitewhere.event.persistence.influxdb.InfluxDbDeviceMeasurement;
import com.sitewhere.event.persistence.influxdb.InfluxDbDeviceStateChange;
import com.sitewhere.event.processing.OutboundPayloadEnrichmentLogic;
import com.sitewhere.event.spi.microservice.IEventManagementMicroservice;
import com.sitewhere.event.spi.microservice.IEventManagementTenantEngine;
import com.sitewhere.microservice.api.device.IDeviceManagement;
import com.sitewhere.microservice.security.SystemUserCallable;
import com.sitewhere.rest.model.device.event.DeviceEventContext;
import com.sitewhere.spi.SiteWhereException;
import com.sitewhere.spi.device.IDevice;
import com.sitewhere.spi.device.IDeviceAssignment;
import com.sitewhere.spi.device.event.DeviceEventType;
import com.sitewhere.spi.device.event.IDeviceEvent;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import io.prometheus.client.Counter;

/**
 * Completes the outbound processing of the writes that the InfluxDB subscription
 * of each tenant database forwards to {@link #PATH}.
 */
public class InfluxWriteEndpoint implements HttpHandler {

    public static final String PATH = "/write";

    public static final String SUBSCRIPTION_NAME = "sitewhere_outbound";

    /** Tenant engines by InfluxDB database */
    public static final Map<String, IEventManagementTenantEngine> TENANTS = new ConcurrentHashMap<>();

    private static final Log LOGGER = LogFactory.getLog(InfluxWriteEndpoint.class);

    private static final Counter LINES_RECEIVED = Counter.build().name("sitewhere_influxwrite_lines_received")
	    .help("Count of line protocol lines received on the /write endpoint.").register();

    private static final Counter EVENTS_DELIVERED = Counter.build().name("sitewhere_influxwrite_events_delivered")
	    .help("Count of events reconstructed from line protocol and delivered to outbound processing.").register();

    private static final Counter LINES_FAILED = Counter.build().name("sitewhere_influxwrite_lines_failed")
	    .help("Count of line protocol lines which could not be processed.").register();

    @Override
    public void handle(HttpExchange exchange) throws IOException {
	try {
	    String query = exchange.getRequestURI().getQuery(), database = null;
	    for (String param : query != null ? query.split("&") : new String[0]) {
		if (param.startsWith("db=")) {
		    database = param.substring(3);
		    break;
		}
	    }
	    IEventManagementTenantEngine tenantEngine;
	    if (!"POST".equals(exchange.getRequestMethod())) {
		LOGGER.warn("Received non-POST request on /write endpoint (ignored).");
		respond(exchange, 405, "Method not allowed");
	    } else if (database == null) {
		respond(exchange, 400, "Missing 'db' query parameter");
	    } else if ((tenantEngine = TENANTS.get(database)) == null) {
		LOGGER.warn(String.format("Write received for unknown InfluxDB database '%s'.", database));
		respond(exchange, 404, "Unknown database");
	    } else {
		ByteArrayOutputStream body = new ByteArrayOutputStream();
		byte[] chunk = new byte[4096];
		for (int read; (read = exchange.getRequestBody().read(chunk)) != -1;) {
		    body.write(chunk, 0, read);
		}
		List<Line> lines = new ArrayList<>();
		for (String line : new String(body.toByteArray(), StandardCharsets.UTF_8).split("\n")) {
		    String trimmed = line.trim();
		    if (trimmed.length() > 0 && !trimmed.startsWith("#")) {
			lines.add(new Line(trimmed));
		    }
		}
		LINES_RECEIVED.inc(lines.size());
		boolean allFailed = process(tenantEngine, lines) == lines.size() && !lines.isEmpty();
		respond(exchange, allFailed ? 500 : 204, allFailed ? "Unable to process line protocol payload" : "");
	    }
	} catch (SiteWhereException e) {
	    LOGGER.error("Unable to process write request.", e);
	    respond(exchange, 400, "Bad request");
	} catch (Throwable t) {
	    LOGGER.error("Unhandled exception processing write request.", t);
	    respond(exchange, 500, "Server error");
	} finally {
	    exchange.close();
	}
    }

    /** Delivers the lines as the system user: device management needs a user context. Returns the failures. */
    private static int process(IEventManagementTenantEngine tenantEngine, List<Line> lines) throws Exception {
	return new SystemUserCallable<Integer>(tenantEngine) {
	    @Override
	    public Integer runAsSystemUser() {
		int failures = 0;
		for (Line line : lines) {
		    try {
			IDeviceEvent event = line.toEvent();
			OutboundPayloadEnrichmentLogic.enrichAndDeliver(tenantEngine, context(tenantEngine, event), event);
			EVENTS_DELIVERED.inc();
		    } catch (Exception e) {
			failures++;
			LINES_FAILED.inc();
			LOGGER.error(String.format("Unable to process line protocol entry: %s", line), e);
		    }
		}
		return failures;
	    }
	}.call();
    }

    private static DeviceEventContext context(IEventManagementTenantEngine tenantEngine, IDeviceEvent event)
	    throws SiteWhereException {
	IDeviceManagement devices = ((IEventManagementMicroservice) tenantEngine.getMicroservice())
		.getDeviceManagement();
	IDevice device = devices.getDevice(event.getDeviceId());
	if (device == null) {
	    throw new SiteWhereException("Device not found: " + event.getDeviceId());
	}
	IDeviceAssignment assignment = devices.getDeviceAssignment(event.getDeviceAssignmentId());
	if (assignment == null) {
	    throw new SiteWhereException("Device assignment not found: " + event.getDeviceAssignmentId());
	}
	DeviceEventContext context = new DeviceEventContext();
	context.setDeviceId(event.getDeviceId());
	context.setDeviceAssignmentId(event.getDeviceAssignmentId());
	context.setCustomerId(event.getCustomerId() != null ? event.getCustomerId() : assignment.getCustomerId());
	context.setAreaId(event.getAreaId() != null ? event.getAreaId() : assignment.getAreaId());
	context.setAssetId(event.getAssetId() != null ? event.getAssetId() : assignment.getAssetId());
	context.setDeviceToken(device.getToken());
	context.setDeviceTypeId(device.getDeviceTypeId());
	context.setParentDeviceId(device.getParentDeviceId());
	context.setDeviceStatus(device.getStatus());
	context.setDeviceMetadata(device.getMetadata() != null ? device.getMetadata() : new HashMap<>());
	context.setDeviceAssignmentStatus(assignment.getStatus());
	context.setDeviceAssignmentMetadata(assignment.getMetadata() != null ? assignment.getMetadata() : new HashMap<>());
	return context;
    }

    private static void respond(HttpExchange exchange, int status, String message) throws IOException {
	byte[] body = message.getBytes(StandardCharsets.UTF_8);
	exchange.sendResponseHeaders(status, body.length > 0 ? body.length : -1);
	if (body.length > 0) {
	    try (OutputStream out = exchange.getResponseBody()) {
		out.write(body);
	    }
	}
    }

    /**
     * Creates the subscription copying the writes of database.retention to
     * destination, or recreates it if its destinations differ. It is never
     * dropped, so that writes keep being forwarded while a pod restarts.
     */
    public static String ensureSubscription(Function<Query, QueryResult> influx, String database, String retention,
	    String destination) throws SiteWhereException {
	List<?> existing = findDestinations(influx, database, retention);
	if (existing != null && existing.size() == 1 && String.valueOf(existing.get(0)).equals(destination)) {
	    return "UNCHANGED";
	}
	String on = identifier(SUBSCRIPTION_NAME) + " ON " + identifier(database) + "." + identifier(retention);
	if (existing != null) {
	    query(influx, "DROP SUBSCRIPTION " + on, "not found");
	}
	query(influx, "CREATE SUBSCRIPTION " + on + " DESTINATIONS ALL '"
		+ destination.replace("\\", "\\\\").replace("'", "\\'") + "'", "already exists");
	return existing == null ? "CREATED" : "RECREATED";
    }

    /** Destinations of the subscription, null if it does not exist. */
    private static List<?> findDestinations(Function<Query, QueryResult> influx, String database, String retention)
	    throws SiteWhereException {
	for (QueryResult.Result result : orEmpty(query(influx, "SHOW SUBSCRIPTIONS", "already exists").getResults())) {
	    for (QueryResult.Series series : orEmpty(result.getSeries())) {
		if (database.equals(series.getName()) && series.getValues() != null) {
		    List<String> columns = series.getColumns();
		    int rp = columns.indexOf("retention_policy"), name = columns.indexOf("name");
		    int destinations = columns.indexOf("destinations");
		    for (List<Object> row : series.getValues()) {
			if (retention.equals(row.get(rp)) && SUBSCRIPTION_NAME.equals(row.get(name))) {
			    Object value = row.get(destinations);
			    return value instanceof List ? (List<?>) value
				    : value == null ? Collections.emptyList() : Collections.singletonList(value);
			}
		    }
		}
	    }
	}
	return null;
    }

    /** Runs a query; an error containing benign (a concurrent replica got there first) is not one. */
    private static QueryResult query(Function<Query, QueryResult> influx, String command, String benign)
	    throws SiteWhereException {
	QueryResult result = influx.apply(new Query(command, ""));
	String error = result == null ? "no result"
		: result.getError() != null ? result.getError()
			: orEmpty(result.getResults()).stream().map(QueryResult.Result::getError)
				.filter(Objects::nonNull).findFirst().orElse(null);
	if (error != null && !error.toLowerCase().contains(benign)) {
	    throw new SiteWhereException(String.format("InfluxDB query '%s' failed: %s", command, error));
	}
	return result;
    }

    private static <T> List<T> orEmpty(List<T> list) {
	return list != null ? list : Collections.emptyList();
    }

    private static String identifier(String value) {
	return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    /** Line protocol entry. */
    static class Line {

	String measurement;
	final Map<String, String> tags = new HashMap<>();
	final Map<String, Object> fields = new HashMap<>();
	Long timestampNanos;
	private int pos = 0;

	Line(String line) throws SiteWhereException {
	    try {
		String[] head = split(next(line, false), ',', true);
		measurement = unescape(head[0]);
		for (int i = 1; i < head.length; i++) {
		    String[] pair = split(head[i], '=', false);
		    if (pair.length != 2) {
			throw new IllegalArgumentException("Invalid tag entry: " + head[i]);
		    }
		    tags.put(unescape(pair[0]), unescape(pair[1]));
		}
		String section = next(line, true);
		int start = 0;
		boolean inQuotes = false;
		for (int i = 0; i < section.length(); i++) {
		    if (section.charAt(i) == '\\') {
			i++;
		    } else if (section.charAt(i) == '"') {
			inQuotes = !inQuotes;
		    } else if (section.charAt(i) == ',' && !inQuotes) {
			field(section.substring(start, i));
			start = i + 1;
		    }
		}
		field(section.substring(start));
		timestampNanos = pos < line.length() ? Long.parseLong(next(line, false)) : null;
	    } catch (Exception e) {
		throw new SiteWhereException("Unable to parse line protocol entry: " + line, e);
	    }
	}

	IDeviceEvent toEvent() throws SiteWhereException {
	    String type = tags.get(InfluxDbDeviceEvent.EVENT_TYPE);
	    if (!InfluxDbDeviceEvent.COLLECTION_EVENTS.equals(measurement) || type == null) {
		throw new SiteWhereException("Not an event: measurement '" + measurement + "', type '" + type + "'.");
	    }
	    Map<String, Object> values = new HashMap<>(tags);
	    values.putAll(fields);
	    if (timestampNanos != null) {
		values.put("time", ISODateTimeFormat.dateTime().print(timestampNanos / 1_000_000));
	    }
	    switch (DeviceEventType.valueOf(type)) {
	    case Measurement:
		return InfluxDbDeviceMeasurement.parse(values);
	    case Location:
		return InfluxDbDeviceLocation.parse(values);
	    case Alert:
		return InfluxDbDeviceAlert.parse(values);
	    case CommandInvocation:
		return InfluxDbDeviceCommandInvocation.parse(values);
	    case CommandResponse:
		return InfluxDbDeviceCommandResponse.parse(values);
	    case StateChange:
		return InfluxDbDeviceStateChange.parse(values);
	    default:
		throw new SiteWhereException("No parser found for event type '" + type + "'.");
	    }
	}

	/** Next whitespace-delimited section; quoted keeps the whitespace between quotes. */
	private String next(String line, boolean quoted) {
	    while (pos < line.length() && Character.isWhitespace(line.charAt(pos))) {
		pos++;
	    }
	    int start = pos;
	    boolean inQuotes = false;
	    while (pos < line.length() && (inQuotes || !Character.isWhitespace(line.charAt(pos)))) {
		inQuotes ^= quoted && line.charAt(pos) == '"';
		pos += line.charAt(pos) == '\\' ? 2 : 1;
	    }
	    return line.substring(start, pos);
	}

	private void field(String entry) {
	    if (!entry.isEmpty()) {
		int eq = entry.indexOf('=');
		fields.put(unescape(entry.substring(0, eq)), value(entry.substring(eq + 1)));
	    }
	}

	/** Splits at the delimiters not escaped, keeping the escapes. */
	private static String[] split(String value, char delimiter, boolean keepEmpty) {
	    List<String> parts = new ArrayList<>();
	    StringBuilder current = new StringBuilder();
	    for (int i = 0; i <= value.length(); i++) {
		if (i == value.length() || value.charAt(i) == delimiter) {
		    if (keepEmpty || current.length() > 0) {
			parts.add(current.toString());
		    }
		    current.setLength(0);
		} else if (value.charAt(i) == '\\' && i + 1 < value.length()) {
		    current.append(value.charAt(i)).append(value.charAt(++i));
		} else {
		    current.append(value.charAt(i));
		}
	    }
	    return parts.toArray(new String[0]);
	}

	private static String unescape(String value) {
	    StringBuilder result = new StringBuilder();
	    for (int i = 0; i < value.length(); i++) {
		result.append(value.charAt(value.charAt(i) == '\\' && i + 1 < value.length() ? ++i : i));
	    }
	    return result.toString();
	}

	private static Object value(String raw) {
	    if (raw.startsWith("\"")) {
		return raw.substring(1, raw.length() - 1).replace("\\\"", "\"").replace("\\\\", "\\");
	    } else if ("true".equals(raw) || "false".equals(raw)) {
		return Boolean.valueOf(raw);
	    } else if (raw.endsWith("i")) {
		return Long.parseLong(raw.substring(0, raw.length() - 1));
	    }
	    return Double.parseDouble(raw);
	}
    }
}
