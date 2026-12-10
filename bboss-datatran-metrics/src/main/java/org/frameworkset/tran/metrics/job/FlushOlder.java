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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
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
	private static Logger logger = LoggerFactory.getLogger(FlushOlder.class);
	/**
	 * 老区数据入队的最长等待时间，单位：毫秒，超时后降级为当前线程同步落库
	 */
	private static final long OFFER_TIMEOUT = 1000L;
	private KeyTimeMetrics keyTimeMetrics;
	public FlushOlder(){
		super("KeyTimeMetrics-FlushOlder");
	}

	public void setKeyTimeMetrics(KeyTimeMetrics keyTimeMetrics) {
		this.keyTimeMetrics = keyTimeMetrics;
	}

	private volatile boolean stop;
	private BlockingQueue<Map<String, Map<String, TimeMetric>>> queue = new ArrayBlockingQueue<Map<String,Map<String,TimeMetric>>>(5);
	public void add(Map<String,Map<String, TimeMetric>> timeMetrics){
		synchronized (this){
			if(stop){
				/**
				 * 刷写线程已经停止，直接同步落库，避免数据进入无人消费的队列后丢失
				 */
				persistentOlderSafely(timeMetrics);
				return;
			}
			try {
				/**
				 * 不能用queue.put：队列满时会无限期阻塞当前数据线程，且持有对象锁导致stopFlush无法推进。
				 * 这里改成限时入队，超时则降级为当前线程同步落库
				 */
				if(!queue.offer(timeMetrics, OFFER_TIMEOUT, TimeUnit.MILLISECONDS)){
					logger.warn("FlushOlder queue is full,persist older metrics in caller thread,timeMetrics size:{}", timeMetrics.size());
					persistentOlderSafely(timeMetrics);
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				persistentOlderSafely(timeMetrics);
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
			persistentOlderSafely(timeMetrics);
		}
	}

	/**
	 * 持久化老区指标，异常只记录日志不向外抛出：
	 * 刷写线程出现未捕获异常会直接终止，导致队列再无人消费；数据线程被异常打断则会影响整个同步作业
	 * @param timeMetrics
	 */
	private void persistentOlderSafely(Map<String,Map<String, TimeMetric>> timeMetrics){
		try {
			keyTimeMetrics.persistentOlder(timeMetrics);
		} catch (Throwable e) {
			logger.error("Persist older time metrics failed,metrics size:{}", timeMetrics == null ? 0 : timeMetrics.size(), e);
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
				persistentOlderSafely(timeMetrics);
				continue;
			}
			if (stop) {
				//停止时把队列中剩余的指标数据全部落库后再退出
				while((timeMetrics = queue.poll()) != null){
					persistentOlderSafely(timeMetrics);
				}
				break;
			}
		}
	}
}
