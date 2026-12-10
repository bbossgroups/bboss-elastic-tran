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

import com.frameworkset.util.SimpleStringUtil;
import org.frameworkset.tran.metrics.entity.KeyMetric;
import org.frameworkset.tran.metrics.entity.MapData;
import org.frameworkset.tran.metrics.entity.MetricKey;
import org.frameworkset.tran.metrics.entity.TimeMetric;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.text.DateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

/**
 * <p>Description: Time-Key指标模型中单个时间窗口对应的指标容器</p>
 * <p>holder自身不加锁，对s0/s1分区容器和指标的所有读写都必须在持有外层TimeKeyMetrics写锁的前提下进行</p>
 * <p>Copyright (c) 2020</p>
 * @Date 2022/8/20
 * @author biaoping.yin
 * @version 1.0
 */
public class TimeMetricHolder extends BaseKeyMetrics{
	private static Logger logger = LoggerFactory.getLogger(TimeMetricHolder.class);
	private String metricsSlotTimeKey;
	private Date slotTime;
	private Date lastMetricSlotTime;
	private TimeKeyMetrics timeMetrics;
	public TimeMetricHolder(){
	}

	private String metricTimeKey;

	public void setMetricsSlotTimeKey(String metricsSlotTimeKey) {
		this.metricsSlotTimeKey = metricsSlotTimeKey;
	}

	public String getMetricsSlotTimeKey() {
		return metricsSlotTimeKey;
	}

	@Override
	protected void initMetrics(){

	}
	protected void initKeyMetric(KeyMetric metric,MapData data,MetricKey metricsKey){
		Date time = data.metricsDataTime(metricsKey);
		DateFormat metricsTimeKeyFormat = timeMetrics.getMetricsTimeKeyFormat(data);//data.getMinuteFormat();
		String timeMetricKey = metricsTimeKeyFormat.format(time);
        TimeMetric timeMetric = (TimeMetric)metric;
        MetricUtil.buildMetricTimeField( timeMetric,  data,  time);

		Date slotTime = new Date();
		lastMetricSlotTime = slotTime;
		timeMetric.setSlotTime(slotTime);
		timeMetric.setMetricTimeKey(timeMetricKey);
//		timeMetric.setMetricSlotTimeKey(data.getMinuteFormat().format(slotTime));
//				metric.setMiniute(metricsTime);
		metric.setMetric(metricsKey.getMetricKey());
		try {
			metric.setDataTime(metricsTimeKeyFormat.parse(timeMetricKey));
		} catch (Exception e) {
			logger.error("设置指标时间异常",e);
		}
		metric.init(data);
	}
    /**
     * 计算指标，必须在持有TimeKeyMetrics写锁的前提下调用
     * @param metricsKey
     * @param data
     * @param metricBuilder
     * @return
     */
    public KeyMetric metric(String metricsKey, MapData data, KeyMetricBuilder metricBuilder){
        return metric(new MetricKey( metricsKey),  data,  metricBuilder);
    }
    /**
     * 计算指标，必须在持有TimeKeyMetrics写锁的前提下调用
     * @param metricsKey
     * @param data
     * @param metricBuilder
     * @return
     */
    public KeyMetric metric(MetricKey metricsKey, MapData data, KeyMetricBuilder metricBuilder){
        return metric(metricsKey, data, metricBuilder, null);
    }

    /**
     * 计算指标，必须在持有TimeKeyMetrics写锁的前提下调用
     * @param metricsKey
     * @param data
     * @param metricBuilder
     * @param flushContainers 非空时，把需要刷写的容器收集进去，由调用方在释放外层锁之后提交持久化，
     *                        避免持锁执行可能阻塞的线程池提交动作；为null时直接提交
     * @return
     */
    public KeyMetric metric(MetricKey metricsKey, MapData data, KeyMetricBuilder metricBuilder, List<KeyMetricsContainer> flushContainers)  {
        return metric(metricsKey, data, metricBuilder, flushContainers, false);
    }

    /**
     * 计算指标，必须在持有TimeKeyMetrics写锁的前提下调用
     * @param metricsKey
     * @param data
     * @param metricBuilder
     * @param flushContainers 非空时，把需要刷写的容器收集进去，由调用方在释放外层锁之后提交持久化
     * @param validated 调用方在创建holder之前是否已经完成数据校验，为true时不再重复校验
     * @return
     */
    KeyMetric metric(MetricKey metricsKey, MapData data, KeyMetricBuilder metricBuilder, List<KeyMetricsContainer> flushContainers, boolean validated)  {
		/**
		 * holder自身没有加锁，s0/s1分区容器的查找和交换依赖外层TimeKeyMetrics写锁保护，
		 * 不在锁内调用会导致指标被交换走之后继续累加或者重复创建指标，
		 * 这里直接拒绝调用，而不是静默产生错误的指标数据
		 * todo needtest
		 */
		if(timeMetrics == null || !timeMetrics.isWriteLockHeldByCurrentThread()){
			throw new IllegalStateException("TimeMetricHolder.metric must be called while holding the TimeKeyMetrics write lock.");
		}
		if(!validated && !metricBuilder.validateData( data)){
			if(logger.isDebugEnabled())
				logger.debug("data validate failed:{}", SimpleStringUtil.object2json(data.getData()));
			return null;
		}
		boolean isFull = false;
		KeyMetric keyMetric = null;
		KeyMetricsContainer keyMetricsContainerTemp = keyMetricsContainerS0;
		KeyMetricsContainer persistent = null;
		keyMetric = keyMetricsContainerTemp.getKeyMetric(metricsKey.getMetricKey());
		if(keyMetric == null){
			keyMetric = keyMetricsContainerS1.getKeyMetric(metricsKey.getMetricKey());
		}
		if(keyMetric == null){
			keyMetric =  metricBuilder.build();
            keyMetric.setMetricsLogAPI(timeMetrics.getMetricsLogAPI());
			initKeyMetric(keyMetric,data,metricsKey);

			isFull = !keyMetricsContainerTemp.putKeyMetric(metricsKey.getMetricKey(),keyMetric);
			if(isFull){
				if(keyMetricsContainerS1.isEmpty()) {//交换分区s0和s1
					keyMetricsContainerS0 = keyMetricsContainerS1;
					keyMetricsContainerS1 = keyMetricsContainerTemp;
				}
				else{
					persistent = keyMetricsContainerS1;
					keyMetricsContainerS1 = keyMetricsContainerTemp;
					keyMetricsContainerS0 = buildKeyMetricsContainer();
				}
			}

		}
		keyMetric.increment(data);

		if(persistent != null){
			if(flushContainers != null)
				flushContainers.add(persistent);
			else
				persistent(persistent);
		}


		return keyMetric;

	}
	public String getMetricTimeKey() {
		return metricTimeKey;
	}
	public boolean needPersistent(Date slot){
		return getSlotTime().before(slot);
	}

	/**
	 * 持久化所有到期的指标
	 */
	public void persisteMetrics(){
		for(KeyMetricsContainer container:drainContainers()){
			persistent(container);
		}
	}

	public void stopMetrics(){
		persisteMetrics();
	}

	/**
	 * 把s0/s1中非空的容器摘下并重建容器，容器永远不会被置为null，
	 * 保证后续forceFlush/isEmpty等调用不会出现空指针
	 * @return 待持久化的容器
	 */
	public List<KeyMetricsContainer> drainContainers(){
		List<KeyMetricsContainer> containers = new ArrayList<>(2);
		if(!keyMetricsContainerS0.isEmpty()){
			containers.add(keyMetricsContainerS0);
			keyMetricsContainerS0 = buildKeyMetricsContainer();
		}
		if(!keyMetricsContainerS1.isEmpty()){
			containers.add(keyMetricsContainerS1);
			keyMetricsContainerS1 = buildKeyMetricsContainer();
		}
		return containers;
	}

	/**
	 * 强制执行所有指标数据持久化操作，只摘下待持久化容器，由调用方在锁外提交持久化
	 */

	public void forceFlush(List<KeyMetricsContainer> containers){
		containers.addAll(drainContainers());
	}

	public boolean isTimeWindowOlder(Date slotOldTime){
		/**
		 * holder创建之后、第一条指标真正写入之前（例如指标构建、初始化或者数据时间解析异常），
		 * lastMetricSlotTime还是null，这里按已经超出时间窗口处理，
		 * 让扫描线程把空holder刷写并摘除，避免空指针导致扫描线程每轮都在同一个holder上失败
		 */
		if(lastMetricSlotTime == null){
			return false;
		}
		if(lastMetricSlotTime.before(slotOldTime)){
			return true;
		}
		else{
			return false;
		}
	}
	public void scanPersistentMetrics(PersistentScanCallback persistentScanCallback){
		if(!keyMetricsContainerS1.isEmpty()) {
			keyMetricsContainerS1.scanPersistentMetrics(  persistentScanCallback);
		}
		if(!keyMetricsContainerS0.isEmpty()) {
			keyMetricsContainerS0.scanPersistentMetrics(  persistentScanCallback);
		}

	}

	public boolean isEmpty(){
		return keyMetricsContainerS0.isEmpty() && keyMetricsContainerS1.isEmpty();

	}


	public void setMetricTimeKey(String metricTimeKey) {
		this.metricTimeKey = metricTimeKey;
	}

	public void setSlotTime(Date slotTime) {
		this.slotTime = slotTime;
	}

	public Date getSlotTime() {
		return slotTime;
	}

	public void setTimeMetrics(TimeKeyMetrics timeMetrics) {
		this.timeMetrics = timeMetrics;
	}



}
