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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import java.util.Map;

import org.junit.Test;

import com.sitewhere.spi.SiteWhereException;

/**
 * Tests for InfluxDB v1 line protocol parsing.
 */
public class InfluxLineProtocolTest {

    @Test
    public void testSimpleMeasurement() throws SiteWhereException {
	String line = "events,altid=xxx-123,assignment=7f2b1c2e-1111-2222-3333-444455556666,area=,device=8e13716d-8f8b-480e-a3ac-06b8eec71bb2,type=Measurement eid=\"e6a2e619-1234-4321-abcd-0123456789ab\",mxname=\"engine.temp\",mxvalue=23.4,rcvdate=\"2021-11-08T10:15:30.000+01:00\" 1636360530000000000";
	InfluxWriteEndpoint.Line parsed = new InfluxWriteEndpoint.Line(line);
	assertEquals("events", parsed.measurement);
	assertEquals("Measurement", parsed.tags.get("type"));
	assertEquals("8e13716d-8f8b-480e-a3ac-06b8eec71bb2", parsed.tags.get("device"));
	assertEquals(Long.valueOf(1636360530000000000L), parsed.timestampNanos);

	Map<String, Object> fields = parsed.fields;
	assertEquals("engine.temp", fields.get("mxname"));
	assertEquals(Double.valueOf(23.4), fields.get("mxvalue"));
	assertEquals(23.4, (double) fields.get("mxvalue"), 0.000001);
    }

    @Test
    public void testQuotedStringWithSpecialCharacters() throws SiteWhereException {
	String line = "events,type=Alert,device=8e13716d-8f8b-480e-a3ac-06b8eec71bb2 eid=\"e6a2e619-1234-4321-abcd-0123456789ab\",level=\"Warning\",message=\"Engine\\ temperature\\ exceeded,\\ check\\ sensor\" 1636360530000000000";
	InfluxWriteEndpoint.Line parsed = new InfluxWriteEndpoint.Line(line);
	Map<String, Object> fields = parsed.fields;
	assertEquals("Engine temperature exceeded, check sensor", fields.get("message"));
    }

    @Test
    public void testTypedFields() throws SiteWhereException {
	String line = "events,type=Location,device=d0 latitude=45.75,elevation=137i,active=true";
	InfluxWriteEndpoint.Line parsed = new InfluxWriteEndpoint.Line(line);
	assertEquals(Double.valueOf(45.75), parsed.fields.get("latitude"));
	assertEquals(Long.valueOf(137), parsed.fields.get("elevation"));
	assertEquals(Boolean.TRUE, parsed.fields.get("active"));
	assertNull(parsed.timestampNanos);
    }


    @Test
    public void testValueMapIncludesIsoTime() throws SiteWhereException {
	String line = "events,type=Measurement,device=d0 eid=\"id-1\",mxname=a,mxvalue=1.0 1636360530000000000";
	InfluxWriteEndpoint.Line parsed = new InfluxWriteEndpoint.Line(line);
	assertEquals(Long.valueOf(1636360530000000000L), parsed.timestampNanos);
	assertEquals(Double.valueOf(1.0), parsed.fields.get("mxvalue"));
    }

    @Test(expected = SiteWhereException.class)
    public void testInvalidLineThrows() throws SiteWhereException {
	new InfluxWriteEndpoint.Line("not-a-valid-line");
    }
}
