/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.operators;


import com.amazonaws.services.kinesisanalytics.StreamingJob;
import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestreamwrite.model.MeasureValueType;
import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.google.gson.JsonElement;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.amazonaws.services.kinesisanalytics.operators.TepMeasureGroupDefinition.ACTIVE_ANOMALY_GROUPS;
import static com.amazonaws.services.kinesisanalytics.operators.TepMeasureGroupDefinition.ANOMALY_SCORE_KEY_STREAM11;
import static com.amazonaws.services.kinesisanalytics.operators.TepMeasureGroupDefinition.ANOMALY_SCORE_KEY_STREAM6;
import static com.amazonaws.services.kinesisanalytics.operators.TepMeasureGroupDefinition.ANOMALY_SCORE_KEY_STREAM9;
import static com.amazonaws.services.kinesisanalytics.operators.TepMeasureGroupDefinition.MeasureGroupType;
import static com.amazonaws.services.kinesisanalytics.operators.TepMeasureGroupDefinition.buildGroupMetadataMap;
import static com.amazonaws.services.kinesisanalytics.operators.TepMeasureGroupDefinition.getGroupMembers;
import static com.amazonaws.services.kinesisanalytics.operators.TepMeasureGroupDefinition.isMetadataKey;

@SuppressWarnings("serial")
public class AnomalyJsonToTimestreamPayloadFn extends RichMapFunction<String, List<TimestreamPoint>> {
	protected final ParameterTool parameter;
	private final Logger logger = LoggerFactory.getLogger(getClass());

	public AnomalyJsonToTimestreamPayloadFn(ParameterTool parameter) {
    	this.parameter = parameter;
    }

	StreamingJob overallAnomalyRunner1;
	StreamingJob overallAnomalyRunner2;
	StreamingJob overallAnomalyRunner3;

	@Override
	public void open(Configuration parameters) throws Exception {
		overallAnomalyRunner1 = new StreamingJob(parameter);
		overallAnomalyRunner2 = new StreamingJob(parameter);
		overallAnomalyRunner3 = new StreamingJob(parameter);
		super.open(parameters);
	}

	@Override
	public List<TimestreamPoint> map(String jsonString) {
			HashMap<String, Object> map = new Gson().fromJson(jsonString,
					new TypeToken<HashMap<String, JsonElement>>() {
					}.getType());
			TimestreamPoint container = new TimestreamPoint();

			MeasureGroupType groupType1 = ACTIVE_ANOMALY_GROUPS.get(0);
			MeasureGroupType groupType2 = ACTIVE_ANOMALY_GROUPS.get(1);
			MeasureGroupType groupType3 = ACTIVE_ANOMALY_GROUPS.get(2);

			ArrayList<String> group1 = new ArrayList<>(getGroupMembers(groupType1));
			ArrayList<String> group2 = new ArrayList<>(getGroupMembers(groupType2));
			ArrayList<String> group3 = new ArrayList<>(getGroupMembers(groupType3));

			Map<String, String> analyzedMeasures1 = new HashMap<>(group1.size());
			Map<String, String> analyzedMeasures2 = new HashMap<>(group2.size());
			Map<String, String> analyzedMeasures3 = new HashMap<>(group3.size());
			Map<String, String> timestreamMeasures = new HashMap<>(map.size());

			timestreamMeasures.putAll(buildGroupMetadataMap());

			for (Map.Entry<String, Object> entry : map.entrySet()) {
				String key = entry.getKey();
				String value = entry.getValue().toString();
				boolean grouped = false;
				if (group1.contains(key)) {
					analyzedMeasures1.put(key, value);
					grouped = true;
				}
				if (group2.contains(key)) {
					analyzedMeasures2.put(key, value);
					grouped = true;
				}
				if (group3.contains(key)) {
					analyzedMeasures3.put(key, value);
					grouped = true;
				}
				if (!grouped) {
					timestreamMeasures.put(key, value);
				}
			}

			container.setTime(Instant.now().toEpochMilli());
			container.setTimeUnit("MILLISECONDS");
			container.addDimension("factory", "test-factory-1");

			Double[] measureDoubleValues1 = toSortedDoubleArray(group1, analyzedMeasures1);
			List<String> anomalyScore1 = overallAnomalyRunner1.run(measureDoubleValues1);
			timestreamMeasures.put(ANOMALY_SCORE_KEY_STREAM6, anomalyScore1.get(0));
			timestreamMeasures.putAll(analyzedMeasures1);

			Double[] measureDoubleValues2 = toSortedDoubleArray(group2, analyzedMeasures2);
			List<String> anomalyScore2 = overallAnomalyRunner2.run(measureDoubleValues2);
			timestreamMeasures.put(ANOMALY_SCORE_KEY_STREAM9, anomalyScore2.get(0));
			timestreamMeasures.putAll(analyzedMeasures2);

			Double[] measureDoubleValues3 = toSortedDoubleArray(group3, analyzedMeasures3);
			List<String> anomalyScore3 = overallAnomalyRunner3.run(measureDoubleValues3);
			timestreamMeasures.put(ANOMALY_SCORE_KEY_STREAM11, anomalyScore3.get(0));
			timestreamMeasures.putAll(analyzedMeasures3);

			return timestreamMeasures.entrySet().stream().map(measure -> {
				MeasureValueType valueType = isMetadataKey(measure.getKey())
						? MeasureValueType.VARCHAR
						: MeasureValueType.DOUBLE;
				return new TimestreamPoint(container, measure.getKey(), measure.getValue(), valueType);
			}).collect(Collectors.toList());
	}

	private static Double[] toSortedDoubleArray(List<String> sortedKeys, Map<String, String> measureMap) {
		Double[] result = new Double[sortedKeys.size()];
		for (int i = 0; i < sortedKeys.size(); i++) {
			String val = measureMap.get(sortedKeys.get(i));
			result[i] = (val != null) ? Double.parseDouble(val) : 0.0;
		}
		return result;
	}
}
