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
 * <p>Description: Key-Time指标计算模型</p>
 * <p></p>
 * <p>Copyright (c) 2020</p>
 * @Date 2020/5/28 20:42
 * @author biaoping.yin
 * @version 1.0
 */
public abstract class KeyTimeMetrics implements BaseMetrics {
	private String metricsName = "KeyTimeMetrics";
	private ReadWriteLock lock = new ReentrantReadWriteLock();
	private Lock read = lock.readLock();
	private Lock write = lock.writeLock();
	private FlushOlder flushOlder;
	/**
	 * 新区和老区大小：做多存放指标个数
	 */
	private int segmentBoundSize = 10000000;

	public void setSegmentBoundSize(int segmentBoundSize) {
		this.segmentBoundSize = segmentBoundSize;
	}

	public int getSegmentBoundSize() {
		return segmentBoundSize;
	}

	/**
	 * 用来保存基于时间窗口各个指标的统计数据
	 *  Map<指标,Map<分钟,Metric>> metrics
	 */
	//新区
	private Map<String,Map<String, TimeMetric>> timeMetrics0 ;
	//老区
	private Map<String,Map<String, TimeMetric>> timeMetrics1 ;
	public Map<String, TimeMetric> getTimeKeyMetrics(String metricsKey){
		/**
		 * 外层容器是普通HashMap，读写都必须在写锁内完成，
		 * 不能在锁外做快速路径读取，否则并发扩容时可能读不到指标或者破坏容器结构
		 */
		Map<String,Map<String, TimeMetric>> timeMetrics0Temp = null;
		Map<String, TimeMetric> metric;
		write.lock();
		try {
			metric = timeMetrics1.get(metricsKey);//老区
			if(metric == null){
				metric = timeMetrics0.get(metricsKey);//新区
			}
			if(metric == null) {
				if(timeMetrics0.size() >= segmentBoundSize){
					/**
					 * 新区已满：把老区移交给刷写线程，新区升级为老区，重新初始化新区。
					 * 老区中的内层容器由刷写线程冻结之后持久化，写入线程一旦发现容器被冻结会重新获取容器，
					 * 不会再写入已经移交出去的容器
					 */
					timeMetrics0Temp = timeMetrics1;
					timeMetrics1 = timeMetrics0;
					timeMetrics0 = new HashMap<>();
				}
				metric = new TimeMetricMap();
				timeMetrics0.put(metricsKey, metric);
			}
		}
		finally {
			write.unlock();
		}
		/**
		 * 队列满了put会阻塞，必须放到锁外执行，避免阻塞指标写入线程
		 */
		if(timeMetrics0Temp != null && !timeMetrics0Temp.isEmpty()){
			logger.info("timeMetrics0 and timeMetrics1 is full, force flush timeMetrics1");
			flushOlder.add(timeMetrics0Temp);
		}
		return metric;
	}
	private int persistentDataHolderSize = 5000;

	public void setPersistentDataHolderSize(int persistentDataHolderSize) {
		this.persistentDataHolderSize = persistentDataHolderSize;
	}

	public void persistentOlder(Map<String,Map<String, TimeMetric>> timeMetricsOlder){
		if(timeMetricsOlder == null || timeMetricsOlder.isEmpty())
			return;
		List<KeyMetric> persistentData = new ArrayList<>();
		for(Map.Entry<String,Map<String, TimeMetric>> entry:timeMetricsOlder.entrySet()){
			Map<String, TimeMetric> metricMap = entry.getValue();
			if(metricMap == null)
				continue;
			synchronized (metricMap) {
				if(metricMap instanceof TimeMetricMap){
					TimeMetricMap timeMetricMap = (TimeMetricMap)metricMap;
					if(timeMetricMap.isFrozen())//已经被其他刷写流程接管，避免重复持久化
						continue;
					/**
					 * 冻结容器，保证之后持有该容器的写入线程会重新获取新容器，
					 * 不会把指标写入已经持久化过的孤儿容器
					 */
					timeMetricMap.freeze();
				}
				persistentData.addAll(metricMap.values());
				metricMap.clear();
			}
		}
		timeMetricsOlder.clear();
		if(persistentData.isEmpty())
			return;
		int batchSize = persistentDataHolderSize > 0 ? persistentDataHolderSize : persistentData.size();
		for(int i = 0; i < persistentData.size(); i += batchSize){
			metricsPersistent.persistent(new ArrayList<>(persistentData.subList(i, Math.min(i + batchSize, persistentData.size()))));
		}
	}

	private boolean needPersistent(Date slot, TimeMetric metric){
		return metric.getSlotTime().before(slot);
	}









	public Collection<KeyMetric> scanPersistentMetrics(){
        if(logger.isDebugEnabled()) {
            logger.debug("Scan persistent keytime metrics begin.....");
        }
        long start = System.currentTimeMillis();
		Date slot = TimeUtil.addDateSeconds(new Date(),metricsConfig.getTimeWindows());
		final List<KeyMetric>  persistentData = new ArrayList<>();
		read.lock();
		try {

			if(timeMetrics0.size() > 0) {
				_scanPersistentMetrics(persistentData, slot, timeMetrics0);
			}
			if(timeMetrics1.size() > 0) {
				_scanPersistentMetrics(persistentData, slot, timeMetrics1);
			}

		}
		finally {
			read.unlock();
		}
        if(logger.isDebugEnabled()) {
            long end = System.currentTimeMillis();
            if (persistentData != null) {
                logger.debug("Scan persistent keytime metrics complete,persistent metrics:{},take times:{} ms", persistentData.size(), end - start);
            } else {
                logger.debug("Scan persistent keytime metrics complete,persistent metrics:0,take times:{} ms", end - start);
            }
        }
        
		return persistentData;
	}

	private void _scanPersistentMetrics(final List<KeyMetric>  persistentData,Date slot,Map<String,Map<String, TimeMetric>> timeMetrics){
		timeMetrics.entrySet().forEach((entry) -> {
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
//							topersistent(metricsKey, persistentData, minutesMetric.getKey(), metric);
					}
					else{//数据的顺序性，后续无需扫描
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

	private static Logger logger = LoggerFactory.getLogger(KeyTimeMetrics.class);
	public DateFormat getMetricsTimeKeyFormat(MapData data){

        return MetricUtil.getMetricsTimeKeyFormat(this.timeWindowType,data);
	}
    public TimeMetric metric(String metricsKey, MapData data, KeyMetricBuilder metricBuilder)  {
        return metric(new MetricKey( metricsKey),  data,  metricBuilder);
    }
	public TimeMetric metric(MetricKey metricsKey, MapData data, KeyMetricBuilder metricBuilder)  {
		if(!metricBuilder.validateData( data)){
			if(logger.isDebugEnabled())
				logger.debug("data validate failed:{}", SimpleStringUtil.object2json(data.getData()));
			return null;
		}
		Date time = data.metricsDataTime(metricsKey);
		DateFormat dateFormat = this.getMetricsTimeKeyFormat(data);//data.getMinuteFormat();
		DateFormat metricTimeDateFormat = dateFormat;
		String metricsTime = dateFormat.format(time);
		Map<String, TimeMetric> metrics = getTimeKeyMetrics( metricsKey.getMetricKey());
		TimeMetric metric = null;
		while (true) {
			boolean frozen = false;
			synchronized (metrics) {
				/**
				 * 容器已经被容量溢出移交或者强制刷写流程冻结，
				 * 说明容器中的数据已经持久化，必须重新获取容器继续累加，否则指标会丢失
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
						try {
							metric.setDataTime(metricTimeDateFormat.parse(metricsTime));
						} catch (Exception e) {
							logger.error("设置指标时间异常",e);
						}


						metric.setSlotTime(new Date());
						metric.setMetricTimeKey(metricsTime);
//					metric.setMetricSlotTimeKey(MetricsConfig.getMinuteFormat().format(metric.getSlotTime()));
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


	private KeyTimeScanTask metricsThread;
	private MetricsConfig metricsConfig;
	private KeyMetricsPersistent metricsPersistent;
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

	public void init(){
		timeMetrics0 = new HashMap<String, Map<String, TimeMetric>>();
		timeMetrics1 = new HashMap<String, Map<String, TimeMetric>>();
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
		KeyTimeScanTask scanTask = new KeyTimeScanTask("KeyTimeScanTask-"+metricsName);
		scanTask.setMetricsConfig(metricsConfig);
		scanTask.setMetricsPersistent(metricsPersistent);
		scanTask.setMetrics(this);
		scanTask.start();
		metricsThread = scanTask;
//		ShutdownUtil.addShutdownHook(new Runnable() {
//			@Override
//			public void run() {
//				stopMetrics();
//			}
//		});
		flushOlder = new FlushOlder();
		flushOlder.setKeyTimeMetrics(this);
		flushOlder.start();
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
			flushOlder.stopFlush();
			forceFlush(true,true);
//            this.metricsPersistent.stop();
		}
        if(metricsPersistent != null)
            metricsPersistent.stop();
	}

	public List<KeyMetric> getAll(){
		final List<KeyMetric>  persistentData = new ArrayList<>();
		read.lock();
		try {

			timeMetrics0.entrySet().forEach((entry) -> {
				final Map<String, TimeMetric> metricMap = entry.getValue();
				synchronized (metricMap) {
					Iterator<Map.Entry<String,TimeMetric>> iterator = metricMap.entrySet().iterator();
					while(iterator.hasNext()) {
						Map.Entry<String,TimeMetric> minutesMetric = iterator.next();
						TimeMetric metric = minutesMetric.getValue();
						persistentData.add(metric);

					}
					metricMap.clear();
				}
			});
			timeMetrics1.entrySet().forEach((entry) -> {
				final Map<String, TimeMetric> metricMap = entry.getValue();
				synchronized (metricMap) {
					Iterator<Map.Entry<String,TimeMetric>> iterator = metricMap.entrySet().iterator();
					while(iterator.hasNext()) {
						Map.Entry<String,TimeMetric> minutesMetric = iterator.next();
						TimeMetric metric = minutesMetric.getValue();
						persistentData.add(metric);

					}
					metricMap.clear();
				}
			});
		}
		finally {
			read.unlock();
		}
		return persistentData;
	}

	/**
	 * 强制将指标持久化
	 */
    @Override
	public  void forceFlush(boolean cleanMetricsKey,boolean waitComplete) {
		logger.info("Force Flush timemetrics start.waitComplete:{},cleanMetricsKey:{}",waitComplete,cleanMetricsKey);
		long s = System.currentTimeMillis();
		List<List<KeyMetric>> batches = new ArrayList<>();
		if(!cleanMetricsKey) {
			/**
			 * 不清理指标key：指标容器保留，后续数据继续累加
			 */
			read.lock();
			try {
				MetricUtil.collectBatches(batches,timeMetrics0, false, persistentDataHolderSize);
				MetricUtil.collectBatches(batches,timeMetrics1, false, persistentDataHolderSize);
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
				MetricUtil.collectBatches(batches,timeMetrics0, true, persistentDataHolderSize);
				MetricUtil.collectBatches(batches,timeMetrics1, true, persistentDataHolderSize);
				timeMetrics0.clear();
				timeMetrics1.clear();
			} finally {
				write.unlock();
			}
		}
		/**
		 * 线程池提交和等待全部放到锁外执行，避免持锁阻塞指标写入线程
		 */
		List<Future> futures = new ArrayList<>();
		Future future = null;
		for(List<KeyMetric> batch:batches){
			future = MetricUtil.persistentQuietly(metricsPersistent,batch,"KeyTimeMetrics.forceFlush");
			if(future != null) {
				futures.add(future);
			}
		}
		if(waitComplete && futures.size() > 0){
			MetricUtil.awaitFutures(futures);
		}
		logger.info("Force Flush keytimemetrics complete elapse:{} ms.",System.currentTimeMillis() - s);
	}


	public String getMetricsName() {
		return metricsName;
	}

	public void setMetricsName(String metricsName) {
		this.metricsName = metricsName;
	}
}
