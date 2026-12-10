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

import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * <p>Description: 时间维度指标老区刷写线程</p>
 * <p>停止时必须把队列中已经移出主容器的指标全部落库，否则这部分指标将永久丢失</p>
 * <p>Copyright (c) 2020</p>
 * @author biaoping.yin
 * @version 1.0
 */
public class FlushOlder  extends Thread{
	private KeyTimeMetrics keyTimeMetrics;
	public FlushOlder(){
		super("KeyTimeMetrics-FlushOlder");
	}

	public void setKeyTimeMetrics(KeyTimeMetrics keyTimeMetrics) {
		this.keyTimeMetrics = keyTimeMetrics;
	}

	private volatile boolean stop;
	private BlockingQueue<Map<String, Map<String, TimeMetric>>> queue = new java.util.concurrent.ArrayBlockingQueue<Map<String,Map<String,TimeMetric>>>(5);
	public void add(Map<String,Map<String, TimeMetric>> timeMetrics){
		synchronized (this){
			if(stop){
				/**
				 * 刷写线程已经停止，直接同步落库，避免数据进入无人消费的队列后丢失
				 */
				keyTimeMetrics.persistentOlder(timeMetrics);
				return;
			}
			try {
				queue.put(timeMetrics);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				keyTimeMetrics.persistentOlder(timeMetrics);
			}
		}
	}
	public void stopFlush(){
		synchronized (this){
			if(stop)
				return;
			stop = true;
		}
		try {
			interrupt();
			this.join();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
		/**
		 * 兜底：正常流程下队列已经被刷写线程排空，这里再检查一次，防止停止瞬间新入队的数据残留
		 */
		Map<String,Map<String, TimeMetric>> timeMetrics;
		while((timeMetrics = queue.poll()) != null){
			keyTimeMetrics.persistentOlder(timeMetrics);
		}
	}
	public void run(){
		while (true){
			Map<String,Map<String, TimeMetric>> timeMetrics = null;
			try {
				timeMetrics = queue.poll(1L, TimeUnit.SECONDS);
			} catch (InterruptedException e) {
				timeMetrics = null;
			}
			if(timeMetrics != null) {
				keyTimeMetrics.persistentOlder(timeMetrics);
				continue;
			}
			if (stop) {
				//停止时把队列中剩余的指标数据全部落库后再退出
				while((timeMetrics = queue.poll()) != null){
					keyTimeMetrics.persistentOlder(timeMetrics);
				}
				break;
			}
		}
	}
}
