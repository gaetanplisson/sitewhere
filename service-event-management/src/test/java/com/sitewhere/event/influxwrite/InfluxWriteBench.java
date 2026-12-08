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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.influxdb.dto.Point;
import org.junit.Assume;
import org.junit.Test;

import com.sitewhere.event.persistence.influxdb.InfluxDbDeviceAlert;
import com.sitewhere.event.persistence.influxdb.InfluxDbDeviceEvent;
import com.sitewhere.event.persistence.influxdb.InfluxDbDeviceLocation;
import com.sitewhere.event.persistence.influxdb.InfluxDbDeviceMeasurement;
import com.sitewhere.event.spi.microservice.IEventManagementMicroservice;
import com.sitewhere.event.spi.microservice.IEventManagementTenantEngine;
import com.sitewhere.microservice.api.device.IDeviceManagement;
import com.sitewhere.microservice.security.SiteWhereAuthentication;
import com.sitewhere.rest.model.device.Device;
import com.sitewhere.rest.model.device.DeviceAssignment;
import com.sitewhere.rest.model.device.event.DeviceAlert;
import com.sitewhere.rest.model.device.event.DeviceLocation;
import com.sitewhere.rest.model.device.event.DeviceMeasurement;
import com.sitewhere.spi.device.event.AlertLevel;
import com.sitewhere.spi.device.event.AlertSource;
import com.sitewhere.spi.microservice.security.ISystemUser;
import com.sun.management.ThreadMXBean;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpPrincipal;

/**
 * CPU cost of a POST /write: the desync-influx version (package old) against
 * the current one, on lines written by the InfluxDbDevice* builders, with
 * device management and the outbound producer faked. The two run in turn,
 * on an in-memory exchange; prints the median CPU time and allocation of the
 * thread per request. Opt-in, as a measurement is not a pass/fail result:
 * {@code just bench-influxwrite}, or INFLUXWRITE_BENCH=1 when running it.
 */
public class InfluxWriteBench {

    private static final String DATABASE = "tenant_bench";
    private static final UUID DEVICE_ID = UUID.randomUUID();
    private static final UUID ASSIGNMENT_ID = UUID.randomUUID();
    private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    private IEventManagementTenantEngine tenantEngine;
    private long delivered;

    /** In-memory exchange: no network in the measurement. */
    private static class Exchange extends HttpExchange {
	final URI uri;
	final InputStream body;
	final Headers responseHeaders = new Headers();
	final ByteArrayOutputStream response = new ByteArrayOutputStream();
	int status;

	Exchange(byte[] payload) {
	    this.uri = URI.create("/write?db=" + DATABASE + "&rp=autogen&precision=ns");
	    this.body = new ByteArrayInputStream(payload);
	}

	public Headers getRequestHeaders() {
	    return new Headers();
	}

	public Headers getResponseHeaders() {
	    return responseHeaders;
	}

	public URI getRequestURI() {
	    return uri;
	}

	public String getRequestMethod() {
	    return "POST";
	}

	public HttpContext getHttpContext() {
	    return null;
	}

	public void close() {
	}

	public InputStream getRequestBody() {
	    return body;
	}

	public OutputStream getResponseBody() {
	    return response;
	}

	public void sendResponseHeaders(int code, long length) {
	    status = code;
	}

	public InetSocketAddress getRemoteAddress() {
	    return null;
	}

	public int getResponseCode() {
	    return status;
	}

	public InetSocketAddress getLocalAddress() {
	    return null;
	}

	public String getProtocol() {
	    return "HTTP/1.1";
	}

	public Object getAttribute(String name) {
	    return null;
	}

	public void setAttribute(String name, Object value) {
	}

	public void setStreams(InputStream i, OutputStream o) {
	}

	public HttpPrincipal getPrincipal() {
	    return null;
	}
    }

    /** Lines as InfluxDB forwards them: written by the InfluxDbDevice* builders. */
    private static String line(int i) throws Exception {
	Point.Builder builder = InfluxDbDeviceEvent.createBuilder();
	Date date = new Date(1636360530000L + i);
	switch (i % 3) {
	case 0: {
	    DeviceMeasurement m = new DeviceMeasurement();
	    fill(m, date);
	    m.setName("engine.temp");
	    m.setValue(java.math.BigDecimal.valueOf(20.0 + i % 50));
	    InfluxDbDeviceMeasurement.saveToBuilder(m, builder);
	    break;
	}
	case 1: {
	    DeviceLocation l = new DeviceLocation();
	    fill(l, date);
	    l.setLatitude(java.math.BigDecimal.valueOf(45.75));
	    l.setLongitude(java.math.BigDecimal.valueOf(4.85));
	    l.setElevation(java.math.BigDecimal.valueOf(137.0));
	    InfluxDbDeviceLocation.saveToBuilder(l, builder);
	    break;
	}
	default: {
	    DeviceAlert a = new DeviceAlert();
	    fill(a, date);
	    a.setType("engine.overheat");
	    a.setLevel(AlertLevel.Warning);
	    a.setSource(AlertSource.Device);
	    a.setMessage("Engine temperature exceeded, check sensor");
	    InfluxDbDeviceAlert.saveToBuilder(a, builder);
	}
	}
	return builder.build().lineProtocol();
    }

    private static void fill(com.sitewhere.rest.model.device.event.DeviceEvent e, Date date) {
	e.setId(UUID.randomUUID());
	e.setAlternateId("alt-" + date.getTime());
	e.setDeviceId(DEVICE_ID);
	e.setDeviceAssignmentId(ASSIGNMENT_ID);
	e.setCustomerId(UUID.randomUUID());
	e.setAreaId(UUID.randomUUID());
	e.setAssetId(UUID.randomUUID());
	e.setEventDate(date);
	e.setReceivedDate(date);
	Map<String, String> meta = new HashMap<>();
	meta.put("source", "bench");
	e.setMetadata(meta);
    }

    private static Object common(Object proxy, Method method, Object[] args) {
	switch (method.getName()) {
	case "hashCode":
	    return System.identityHashCode(proxy);
	case "equals":
	    return proxy == args[0];
	case "toString":
	    return "proxy";
	}
	Class<?> type = method.getReturnType();
	if (boolean.class.equals(type)) {
	    return Boolean.FALSE;
	} else if (int.class.equals(type)) {
	    return Integer.valueOf(0);
	} else if (long.class.equals(type)) {
	    return Long.valueOf(0);
	}
	return null;
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> iface, InvocationHandler handler) {
	return (T) Proxy.newProxyInstance(InfluxWriteBench.class.getClassLoader(), new Class<?>[] { iface }, handler);
    }

    private void setUp() {
	SiteWhereAuthentication system = new SiteWhereAuthentication("system", Collections.emptyList(), "jwt");
	Device device = new Device();
	device.setId(DEVICE_ID);
	device.setToken("device-token");
	device.setDeviceTypeId(UUID.randomUUID());
	DeviceAssignment assignment = new DeviceAssignment();
	assignment.setId(ASSIGNMENT_ID);
	ISystemUser systemUser = proxy(ISystemUser.class,
		(p, m, a) -> "getAuthentication".equals(m.getName()) ? system : common(p, m, a));
	IDeviceManagement devices = proxy(IDeviceManagement.class,
		(p, m, a) -> "getDevice".equals(m.getName()) ? device
			: "getDeviceAssignment".equals(m.getName()) ? assignment : common(p, m, a));
	IEventManagementMicroservice microservice = proxy(IEventManagementMicroservice.class,
		(p, m, a) -> "getSystemUser".equals(m.getName()) ? systemUser
			: "getDeviceManagement".equals(m.getName()) ? devices : common(p, m, a));
	Object producer = proxy(com.sitewhere.event.spi.kafka.IOutboundEventsProducer.class, (p, m, a) -> {
	    if ("send".equals(m.getName())) {
		delivered++;
	    }
	    return common(p, m, a);
	});
	tenantEngine = proxy(IEventManagementTenantEngine.class,
		(p, m, a) -> "getMicroservice".equals(m.getName()) ? microservice
			: "getTenantEngine".equals(m.getName()) ? tenantEngine
				: "getOutboundEventsProducer".equals(m.getName()) ? producer : common(p, m, a));
    }

    /** CPU ns and allocated bytes per request, for count requests. */
    private long[] run(HttpHandler handler, byte[] payload, int count) throws Exception {
	long tid = Thread.currentThread().getId();
	long cpu = THREADS.getCurrentThreadCpuTime(), alloc = THREADS.getThreadAllocatedBytes(tid);
	for (int i = 0; i < count; i++) {
	    Exchange exchange = new Exchange(payload);
	    handler.handle(exchange);
	    if (exchange.status != 204) {
		throw new IllegalStateException("status " + exchange.status);
	    }
	}
	return new long[] { (THREADS.getCurrentThreadCpuTime() - cpu) / count,
		(THREADS.getThreadAllocatedBytes(tid) - alloc) / count };
    }

    private static long median(List<Long> values) {
	List<Long> sorted = new ArrayList<>(values);
	Collections.sort(sorted);
	return sorted.get(sorted.size() / 2);
    }

    private void scenario(String name, int linesPerRequest, int requests, HttpHandler oldHandler,
	    HttpHandler newHandler) throws Exception {
	StringBuilder body = new StringBuilder();
	for (int i = 0; i < linesPerRequest; i++) {
	    body.append(line(i)).append('\n');
	}
	byte[] payload = body.toString().getBytes(StandardCharsets.UTF_8);
	List<Long> oldCpu = new ArrayList<>(), newCpu = new ArrayList<>(), oldAlloc = new ArrayList<>(),
		newAlloc = new ArrayList<>();
	for (int round = 0; round < 45; round++) {
	    boolean oldFirst = round % 2 == 0;
	    long[] first = run(oldFirst ? oldHandler : newHandler, payload, requests);
	    long[] second = run(oldFirst ? newHandler : oldHandler, payload, requests);
	    long[] o = oldFirst ? first : second, n = oldFirst ? second : first;
	    if (round >= 5) { // warmup rounds
		oldCpu.add(o[0]);
		newCpu.add(n[0]);
		oldAlloc.add(o[1]);
		newAlloc.add(n[1]);
	    }
	}
	long oc = median(oldCpu), nc = median(newCpu);
	System.out.println(String.format(
		"BENCH %-28s old %8d ns/req  new %8d ns/req  (%+.1f%%)   alloc old %8d B/req  new %8d B/req  (%+.1f%%)",
		name, oc, nc, 100.0 * (nc - oc) / oc, median(oldAlloc), median(newAlloc),
		100.0 * (median(newAlloc) - median(oldAlloc)) / median(oldAlloc)));
    }

    @Test
    public void bench() throws Exception {
	Assume.assumeTrue("set INFLUXWRITE_BENCH to run", System.getenv("INFLUXWRITE_BENCH") != null);
	setUp();
	Map<String, IEventManagementTenantEngine> oldTenants = new ConcurrentHashMap<>();
	oldTenants.put(DATABASE, tenantEngine);
	HttpHandler oldHandler = new com.sitewhere.event.influxwrite.old.InfluxWriteEndpoint(oldTenants::get)
		.createHandler();
	InfluxWriteEndpoint.TENANTS.put(DATABASE, tenantEngine);
	HttpHandler newHandler = new InfluxWriteEndpoint();
	System.out.println("BENCH sample line: " + line(0));
	scenario("1 line/request (batch=1)", 1, 4000, oldHandler, newHandler);
	scenario("10 lines/request", 10, 600, oldHandler, newHandler);
	scenario("100 lines/request", 100, 60, oldHandler, newHandler);
	System.out.println("BENCH delivered " + delivered);
    }
}
