package org.frameworkset.tran.metrics.job;
/**
 * Copyright 2026 bboss
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import org.frameworkset.tran.metrics.entity.MapData;

import java.text.DateFormat;

/**
 *
 * @author biaoping.yin
 * @Date 2026/12/11
 */
public abstract class BaseTimeMetrics implements BaseMetrics{
	
	/**
	 * 持久化数据扫描时间间隔，单位:毫秒
	 */
	protected long scanInterval = 5000l;
	
	
	/**
	 * 设置持久化数据扫描时间间隔，单位:毫秒
	 */
	public void setScanInterval(long scanInterval) {
		this.scanInterval = scanInterval;
	}
	/**
	 * 持久化数据驻留时间窗口，单位：秒，默认5分钟
	 */
	protected int timeWindows = 60;
	/**
	 * 设置持久化数据扫描窗口，单位：秒
	 */
	public void setTimeWindows(int timeWindows) {
		this.timeWindows = timeWindows;
	}
	public int getTimeWindowType() {
		return timeWindowType;
	}
	
	public void setTimeWindowType(int timeWindowType) {
		this.timeWindowType = timeWindowType;
	}
	
	protected int timeWindowType = MetricsConfig.TIME_WINDOW_TYPE_MINUTE;
	
	public DateFormat getMetricsTimeKeyFormat(MapData data){
		
		return MetricUtil.getMetricsTimeKeyFormat(this.timeWindowType,data);
	}
	
	protected int persistentDataHolderSize = 5000;
	
	public void setPersistentDataHolderSize(int persistentDataHolderSize) {
		this.persistentDataHolderSize = persistentDataHolderSize;
	}
}
