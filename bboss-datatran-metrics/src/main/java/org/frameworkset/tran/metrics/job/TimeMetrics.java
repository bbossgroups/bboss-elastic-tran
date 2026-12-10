package org.frameworkset.tran.metrics.job;
/**
 * Copyright 2020 bboss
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

import com.frameworkset.util.SimpleStringUtil;
import org.frameworkset.tran.metrics.entity.KeyMetric;
import org.frameworkset.tran.metrics.entity.MapData;
import org.frameworkset.tran.metrics.entity.MetricKey;
import org.frameworkset.tran.metrics.entity.TimeMetric;
import org.frameworkset.util.TimeUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.text.DateFormat;
import java.util.*;
import java.util.concurrent.Future;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * <p>Description: </p>
 * <p></p>
 * <p>Copyright (c) 2020</p>
 * @Date 2020/5/28 20:42
 * @author biaoping.yin
 * @version 1.0
 */
public abstract class TimeMetrics implements BaseMetrics{
	private String metricsName = "TimeMetrics";
	private ReadWriteLock lock = new ReentrantReadWriteLock();
	private Lock read = lock.readLock();
	private Lock write = lock.writeLock();

	public String getMetricsName() {
		return metricsName;
	}

	public void setMetricsName(String metricsName) {
		this.metricsName = metricsName;
	}

	/**
	 * 用来保存基于时间窗口各个指标的统计数据
	 *  Map<指标,Map<分钟,Metric>> metrics
	 */
	private Map<String,Map<String, TimeMetric>> timeMetrics = new HashMap<String, Map<String, TimeMetric>>();
	public Map<String, TimeMetric> getTimeKeyMetrics(String metricsKey){
		/**
		 * 外层容器是普通HashMap，读写都必须在写锁内完成，
		 * 不能在锁外做快速路径读取，否则并发扩容时可能读不到指标或者破坏容器结构
		 */
		write.lock();
		try {
			Map<String, TimeMetric> metric = timeMetrics.get(metricsKey);
			if(metric == null) {
				metric = new TimeMetricMap();
				timeMetrics.put(metricsKey, metric);
			}
			return metric;
		}
		finally {
			write.unlock();
		}
	}


	private boolean needPersistent(Date slot, TimeMetric metric){
		return metric.getSlotTime().before(slot);
	}


	public List<KeyMetric> scanPersistentMetrics(){
        if(logger.isDebugEnabled()) {
            logger.debug("Scan persistent time metrics begin.....");
        }
        long start = System.currentTimeMillis();
		Date slot = TimeUtil.addDateSeconds(new Date(),metricsConfig.getTimeWindows());
		final List<KeyMetric>  persistentData = new ArrayList<>();
		read.lock();
		try {

			timeMetrics.entrySet().forEach((entry) -> {
				final String metricsKey = entry.getKey();
				final Map<String, TimeMetric> metricMap = entry.getValue();
				synchronized (metricMap) {
					List<String> metricKeys = new ArrayList<String>();
					Iterator<Map.Entry<String,TimeMetric>> iterator = metricMap.entrySet().iterator();
					while(iterator.hasNext()) {
						Map.Entry<String,TimeMetric> minutesMetric = iterator.next();
						TimeMetric metric = minutesMetric.getValue();
						if (needPersistent(slot, metric)) {
							metricKeys.add(minutesMetric.getKey());
							persistentData.add(metric);
						}
						else{
							break;
						}
					}
					if (metricKeys.size() > 0) {
						for (String key : metricKeys) {
							metricMap.remove(key);
						}
					}
				}
			});
		}
		finally {
			read.unlock();
		}
        if(logger.isDebugEnabled()) {
            long end = System.currentTimeMillis();
            if (persistentData != null) {
                logger.debug("Scan persistent time metrics complete,persistent metrics:{},take times:{} ms", persistentData.size(), end - start);
            } else {
                logger.debug("Scan persistent time metrics complete,persistent metrics:0,take times:{} ms", end - start);
            }
        }
		return persistentData;
	}

	private static Logger logger = LoggerFactory.getLogger(TimeMetrics.class);
	public DateFormat getMetricsTimeKeyFormat(MapData data){

        return MetricUtil.getMetricsTimeKeyFormat(this.timeWindowType,data);
	}
    public TimeMetric metric(String metricsKey, MapData data, KeyMetricBuilder metricBuilder){
        return metric(new MetricKey( metricsKey),   data,   metricBuilder);
    }
	public TimeMetric metric(MetricKey metricsKey, MapData data, KeyMetricBuilder metricBuilder)  {
		if(!metricBuilder.validateData( data)){
			if(logger.isDebugEnabled())
				logger.debug("data validate failed:{}", SimpleStringUtil.object2json(data.getData()));
			return null;
		}
		Map<String, TimeMetric> metrics = getTimeKeyMetrics( metricsKey.getMetricKey());
		Date time = data.metricsDataTime(metricsKey);
		DateFormat dateFormat = this.getMetricsTimeKeyFormat(data);//data.getMinuteFormat();
		DateFormat metricTimeDateFormat = dateFormat;
		String metricsTime = dateFormat.format(time);
		TimeMetric metric = null;
		while (true) {
			boolean frozen = false;
			synchronized (metrics) {
				/**
				 * 容器已经被强制刷写流程冻结，说明容器中的数据已经持久化，
				 * 必须重新获取容器继续累加，否则指标会丢失
				 */
				if(metrics instanceof TimeMetricMap && ((TimeMetricMap)metrics).isFrozen()){
					frozen = true;
				}
				else {
					metric = metrics.get(metricsTime);
					if (metric == null) {
						metric = (TimeMetric)metricBuilder.build();
						metric.setMetricsLogAPI(this.getMetricsLogAPI());
						MetricUtil.buildMetricTimeField( metric,  data,  time);

						metric.setMetric(metricsKey.getMetricKey());
						metric.setSlotTime(new Date());
						metric.setMetricTimeKey(metricsTime);
//					metric.setMetricSlotTimeKey(data.getMinuteFormat().format(metric.getSlotTime()));
						try {
							metric.setDataTime(metricTimeDateFormat.parse(metricsTime));
						} catch (Exception e) {
							logger.error("设置指标时间异常",e);
						}
						metric.init(data);

						metrics.put(metricsTime, metric);
					}
					metric.increment(data);
				}
			}
			if(!frozen){
				break;
			}
			/**
			 * 必须在释放内层容器锁之后再重新获取容器，否则会与刷写流程
			 * （持有写锁再申请内层容器锁）形成锁顺序反转的死锁
			 */
			metrics = getTimeKeyMetrics(metricsKey.getMetricKey());
		}
		return metric;

	}


	private MetricsThread metricsThread;
	private KeyMetricsPersistent metricsPersistent;
	private MetricsConfig metricsConfig;

	public int getTimeWindowType() {
		return timeWindowType;
	}

	public void setTimeWindowType(int timeWindowType) {
		this.timeWindowType = timeWindowType;
	}

	private int timeWindowType = MetricsConfig.TIME_WINDOW_TYPE_MINUTE;
	/**
	 * 持久化数据扫描时间间隔，单位:毫秒
	 */
	private long scanInterval = 5000l;
	/**
	 * 持久化数据驻留时间窗口，单位：秒，默认5分钟
	 */
	private int timeWindows = 60;
	/**
	 * 设置持久化数据扫描窗口，单位：秒
	 */
	public void setTimeWindows(int timeWindows) {
		this.timeWindows = timeWindows;
	}
	/**
	 * 设置持久化数据扫描时间间隔，单位:毫秒
	 */
	public void setScanInterval(long scanInterval) {
		this.scanInterval = scanInterval;
	}
	private int persistentDataHolderSize = 5000;

	public void setPersistentDataHolderSize(int persistentDataHolderSize) {
		this.persistentDataHolderSize = persistentDataHolderSize;
	}

	/**
	 * 强制将指标持久化
	 */
    @Override
	public void forceFlush(boolean cleanMetricsKey,boolean waitComplete){
        long s = System.currentTimeMillis();
		List<List<KeyMetric>> batches = new ArrayList<>();
		if(!cleanMetricsKey) {
			/**
			 * 不清理指标key：指标容器保留，后续数据继续累加
			 */
			read.lock();
			try {
				batches.addAll(MetricUtil.collectBatches(timeMetrics, false, persistentDataHolderSize));
			} finally {
				read.unlock();
			}
		}
		else{
			/**
			 * 清理指标key：冻结并摘除所有容器，写入线程检测到容器被冻结后会重新获取容器，
			 * 避免把指标写入已经持久化过的孤儿容器
			 */
			write.lock();
			try {
				batches.addAll(MetricUtil.collectBatches(timeMetrics, true, persistentDataHolderSize));
				timeMetrics.clear();
			} finally {
				write.unlock();
			}
		}
		/**
		 * 线程池提交和等待全部放到锁外执行，避免持锁阻塞指标写入线程；
		 * 提交失败只记录错误日志，不能把持久化线程池的异常抛给调用方（作业完成回调线程）
		 */
		List<Future> futures = new ArrayList<>(batches.size());
		for(List<KeyMetric> batch:batches){
			Future future = MetricUtil.persistentQuietly(metricsPersistent, batch, "TimeMetrics");
			if(future != null)
				futures.add(future);
		}
		if(waitComplete){
			MetricUtil.awaitFutures(futures);
		}
        logger.info("Force Flush timemetrics complete elapse:{} ms.",System.currentTimeMillis() - s);

	}
	public void init(){
		MetricsConfig metricsConfig = new MetricsConfig();
		metricsConfig.setScanInterval(scanInterval);
		if(timeWindows > 0)
			metricsConfig.setTimeWindows(0-timeWindows);
		else if(timeWindows < 0){
			metricsConfig.setTimeWindows(timeWindows);
		}
		else{
			metricsConfig.setTimeWindows(-300);
		}
		this.metricsConfig = metricsConfig;
		KeyMetricsPersistent metricsPersistent = new KeyMetricsPersistent();
		metricsPersistent.setPersistent(this);
		metricsPersistent.init();
		this.metricsPersistent = metricsPersistent;
		ScanTask scanTask = new ScanTask();
		scanTask.setMetricsConfig(metricsConfig);
		scanTask.setMetricsPersistent(metricsPersistent);
		scanTask.setMetrics(this);
		metricsThread = new MetricsThread(scanTask,"ScanTask-"+metricsName);
		metricsThread.start();
//		ShutdownUtil.addShutdownHook(new Runnable() {
//			@Override
//			public void run() {
//				stopMetrics();
//			}
//		});
	}
    private boolean stoped;
    private Object stopLock = new Object();
    @Override
	public void stopMetrics(){
        if(stoped){
            return;
        }
        synchronized (stopLock){
            if(stoped)
                return;
            stoped = true;
        }
		if(metricsThread != null){

			metricsThread.stopScan();
			forceFlush(true,true);
            
		}
        if(metricsPersistent != null)
            this.metricsPersistent.stop();
	}



}
