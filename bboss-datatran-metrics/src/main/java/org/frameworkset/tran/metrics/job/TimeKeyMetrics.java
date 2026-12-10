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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.locks.ReentrantLock;

/**
 * <p>Description: Time-Key指标计算模型</p>
 * <p></p>
 * <p>Copyright (c) 2020</p>
 * @Date 2020/5/28 20:42
 * @author biaoping.yin
 * @version 1.0
 */
public abstract class TimeKeyMetrics implements BaseMetrics {
	private String metricsName = "TimeKeyMetrics";

	/**
	 * s0和s1区域大小
	 */
	protected int segmentBoundSize = 100000;

	public void setSegmentBoundSize(int segmentBoundSize) {
		this.segmentBoundSize = segmentBoundSize;
	}



	/**
	 * 指标时间key对应的指标数据
	 */


	private Map<String,TimeMetricHolder> timeMetricHolders = new LinkedHashMap<>();
	private ReentrantLock write = new ReentrantLock();






	private static Logger logger = LoggerFactory.getLogger(TimeKeyMetrics.class);






//	/**
//	 * 定时存储指标表数据
//	 * @param metrics
//	 */
//	protected abstract void persistentKeyMetrics(Map<String,KeyMetric> metrics);

	private TimeMetricsScanTask metricsThread;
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
	private long scanInterval = 5000L;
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
		KeyMetricsPersistent metricsPersistent = new KeyMetricsPersistent("TimeKeyMetrics");
		metricsPersistent.setPersistent(this);
		metricsPersistent.init();
		this.metricsPersistent = metricsPersistent;

		TimeMetricsScanTask scanTask = new TimeMetricsScanTask("ScanTask-"+metricsName);
		scanTask.setMetricsConfig(metricsConfig);
		scanTask.setMetrics(this);
		scanTask.start();
		metricsThread = scanTask;
//		ShutdownUtil.addShutdownHook(new Runnable() {
//			@Override
//			public void run() {
//				stopMetrics();
//			}
//		});
	}

	@Override
	public void setMetricsName(String metricsName) {
		this.metricsName = metricsName;
	}

	private boolean needPersistent(Date slot, KeyMetric metric){
		return metric.getSlotTime().before(slot);
	}


	public DateFormat getMetricsTimeKeyFormat(MapData data){
//		if(this.timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_MINUTE) {
//			return data.getMinuteFormat();
//		}
//		else if(this.timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_SECOND)
//			return data.getSecondFormat();
//		else if(this.timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_HOUR)
//			return data.getHourFormat();
//		else if(this.timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_DAY)
//			return data.getDayFormat();
//		else if(this.timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_WEEK)
//			return data.getWeekFormat();
//		else if(this.timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_MONTH)
//			return data.getMonthFormat();
//		return data.getMinuteFormat();
        return MetricUtil.getMetricsTimeKeyFormat(this.timeWindowType,data);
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


		}
		stopTimeMetricHolder();
		if(metricsPersistent != null)
			metricsPersistent.stop();
	}

	/**
	 * 强制执行所有指标数据持久化操作
	 */
    @Override
	public void forceFlush(boolean clearMetricKey,boolean waitComplete){
		long s = System.currentTimeMillis();
		logger.info("Force Flush timemetrics start.");
		List<KeyMetricsContainer> containers = new ArrayList<>();
		write.lock();
		try {

			Iterator<Map.Entry<String, TimeMetricHolder>> iterator = timeMetricHolders.entrySet().iterator();
			while (iterator.hasNext())
			{
				Map.Entry<String, TimeMetricHolder> entry = iterator.next();
				TimeMetricHolder timeMetricHolder = entry.getValue();
				//只摘下待持久化容器，持久化提交放到锁外执行
				timeMetricHolder.forceFlush(containers);
				if(timeMetricHolder.isEmpty()){
					iterator.remove();
				}

			}
		}
		finally {
			write.unlock();
		}
		List<Future> futures = persistentContainers(containers);
		if(waitComplete){
			MetricUtil.awaitFutures(futures);
		}
		logger.info("Force Flush timekeymetrics complete elapse:{} ms.",System.currentTimeMillis() - s);


	}

	/**
	 * 停止时持久化所有指标数据：锁内只摘下容器和清空holder，持久化提交在锁外执行
	 */
	private void stopTimeMetricHolder(){
		List<KeyMetricsContainer> containers = new ArrayList<>();
		write.lock();
		try {

			for(TimeMetricHolder timeMetricHolder:timeMetricHolders.values()){
				containers.addAll(timeMetricHolder.drainContainers());
			}

			timeMetricHolders.clear();

		}
		finally {
			write.unlock();
		}
		persistentContainers(containers);

	}
    public TimeMetric metric(String metricsKey, MapData data, KeyMetricBuilder metricBuilder){
        return metric(new MetricKey( metricsKey),  data,  metricBuilder);
    }
    public TimeMetric metric(MetricKey metricsKey, MapData data, KeyMetricBuilder metricBuilder)  {
		/**
		 * 数据校验必须放在创建和注册时间窗口holder之前，
		 * 校验不通过时直接返回，避免注册出没有任何指标数据的空holder
		 */
		if(!metricBuilder.validateData( data)){
			if(logger.isDebugEnabled())
				logger.debug("data validate failed:{}", SimpleStringUtil.object2json(data.getData()));
			return null;
		}
//		Map<String,TimeMetric> metrics = getTimeMetrics( metricsKey);
		Date time = data.metricsDataTime(metricsKey);
		DateFormat dateFormat = this.getMetricsTimeKeyFormat(data);//data.getMinuteFormat();
//		DateFormat metricTimeDateFormat = dateFormat;
//		String metricsTime = dateFormat.format(time);
		Date slotTime = new Date();
		String metricsTimeKey = dateFormat.format(time);
		String metricsSlotTime = dateFormat.format(slotTime);
		TimeMetricHolder timeMetricHolder = null;
		//锁内只收集需要刷写的容器，持久化提交统一放到锁外执行，避免持锁阻塞
		List<KeyMetricsContainer> flushContainers = new ArrayList<>();
		TimeMetric metric = null;
		boolean newHolder = false;
		write.lock();
		try {

			timeMetricHolder = timeMetricHolders.get(metricsTimeKey);
			if (timeMetricHolder == null) {
				timeMetricHolder = new TimeMetricHolder();
				timeMetricHolder.setMetricsSlotTimeKey(metricsSlotTime);
				timeMetricHolder.setMetricsPersistent(metricsPersistent);
				timeMetricHolder.setTimeMetrics(this);
				timeMetricHolder.setSlotTime(slotTime);
				timeMetricHolder.setSegmentBoundSize(segmentBoundSize);
				timeMetricHolder.setMetricTimeKey(metricsTimeKey);
				timeMetricHolder.init();
				timeMetricHolders.put(metricsTimeKey, timeMetricHolder);
				newHolder = true;
			}
			try {
				//数据校验已经在方法入口完成，这里不再重复校验
				metric = (TimeMetric) timeMetricHolder.metric(metricsKey, data, metricBuilder, flushContainers, true);
			}
			catch (RuntimeException e) {
				/**
				 * 指标构建或者初始化异常时，本次新建的holder不能残留在容器里，
				 * 否则后续扫描线程会反复在同一个空holder上失败
				 */
				if (newHolder && timeMetricHolder.isEmpty()) {
					timeMetricHolders.remove(metricsTimeKey);
				}
				throw e;
			}
		}
		finally {
			write.unlock();
		}
		/**
		 * 容器已经通过分区交换从写入区摘除，持久化提交失败不能影响本次指标计算，
		 * 由persistentContainers记录错误日志，避免把持久化线程池的异常抛给数据处理线程
		 */
		persistentContainers(flushContainers);
		return metric;





	}
	private void _persistent(Collection<KeyMetric> keyMetrics){
		metricsPersistent.persistent(keyMetrics);
	}

	/**
	 * 提交待持久化的容器，必须在释放write锁之后调用。
	 * 提交失败只记录错误日志：容器数据已经从写入区摘除，虽然无法落库，
	 * 但不能把持久化线程池的异常抛给数据处理线程或者扫描线程
	 * @param containers
	 * @return 提交成功的持久化任务，便于调用方按需等待完成
	 */
	private List<Future> persistentContainers(List<KeyMetricsContainer> containers){
		if(containers == null || containers.size() == 0)
			return Collections.emptyList();
		List<Future> futures = new ArrayList<>(containers.size());
		for(KeyMetricsContainer container:containers){
			Future future = MetricUtil.persistentQuietly(metricsPersistent, container.getKeyMetric().values(), "TimeKeyMetrics");
			if(future != null)
				futures.add(future);
		}
		return futures;
	}

	/**
	 * 当前线程是否持有指标写入锁，供TimeMetricHolder校验调用契约
	 * @return
	 */
	boolean isWriteLockHeldByCurrentThread(){
		return write.isHeldByCurrentThread();
	}
	/**
	 * 扫描达到时间窗口阈值的指标
	 */
	public void scanPersistentMetrics(){
        if(logger.isDebugEnabled()) {
            logger.debug("Scan persistent timekey metrics begin.....");
        }
        long start = System.currentTimeMillis();
		Date slot = TimeUtil.addDateSeconds(new Date(),metricsConfig.getTimeWindows());
//		final Map<String,Map<String,TimeMetric>>  persistentData = new HashMap<String,Map<String,TimeMetric>>();
		PersistentDataHolder persistentData = new PersistentDataHolder();
		persistentData.init();
		//锁内只收集待持久化的容器，持久化提交统一放到锁外执行
		List<KeyMetricsContainer> flushContainers = new ArrayList<>();
		write.lock();
		try {

			Iterator<Map.Entry<String, TimeMetricHolder>> iterator = timeMetricHolders.entrySet().iterator();
			while (iterator.hasNext())
			{
				TimeMetricHolder timeMetricHolder = iterator.next().getValue();

				if(timeMetricHolder.needPersistent(slot)){

					if(!timeMetricHolder.isTimeWindowOlder(slot)) {
						timeMetricHolder.scanPersistentMetrics(new PersistentScanCallback() {

							@Override
							public boolean scanTimeMetric2Persistent(KeyMetric keyMetric) {
								if (needPersistent(slot, keyMetric)) {
									persistentData.addKeyMetric(keyMetric);
									return true;
								}
								return false;
							}
						});
					}
					else{//整个操已经到期，全部持久化
						timeMetricHolder.forceFlush(flushContainers);
					}
					if (timeMetricHolder.isEmpty()) {
						//使用迭代器删除，避免在遍历过程中修改容器
						iterator.remove();
					}

				}
				else{ // 由于时间顺序性，所以没有达到时间窗口的后续无需检测
					break;
				}

			}

		}
		finally {
			write.unlock();
		}
		persistentContainers(flushContainers);
		if(persistentData.size() > 0){
			_persistent(persistentData.getPersistentData());
			persistentData.clear();
		}
        if(logger.isDebugEnabled()) {
            long end = System.currentTimeMillis();
            logger.debug("Scan persistent timekey metrics complete,take times:{} ms", end - start);
        }


	}


}
