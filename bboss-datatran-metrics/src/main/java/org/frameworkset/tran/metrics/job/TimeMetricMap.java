package org.frameworkset.tran.metrics.job;
/**
 * Copyright 2022 bboss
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

import org.frameworkset.tran.metrics.entity.TimeMetric;

import java.util.LinkedHashMap;

/**
 * <p>Description: 时间维度指标容器，支持冻结语义</p>
 * <p>容器一旦从主容器中移除（容量溢出移交或者强制刷写清除key），就会被冻结，
 * 写入线程检测到冻结状态后重新获取容器，避免把指标写入已经持久化过的孤儿容器</p>
 * <p>Copyright (c) 2020</p>
 * @author biaoping.yin
 * @version 1.0
 */
class TimeMetricMap extends LinkedHashMap<String, TimeMetric> {
	private volatile boolean frozen;
	boolean isFrozen(){
		return frozen;
	}
	void freeze(){
		frozen = true;
	}
}
