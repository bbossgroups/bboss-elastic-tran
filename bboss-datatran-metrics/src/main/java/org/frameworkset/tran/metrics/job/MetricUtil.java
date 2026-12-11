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

import org.frameworkset.tran.metrics.entity.KeyMetric;
import org.frameworkset.tran.metrics.entity.MapData;
import org.frameworkset.tran.metrics.entity.TimeMetric;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.text.DateFormat;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

/**
 * <p>Description: </p>
 * <p></p>
 * <p>Copyright (c) 2020</p>
 * @Date 2020/9/21 11:54
 * @author biaoping.yin
 * @version 1.0
 */
public abstract class MetricUtil {
	private static Logger logger = LoggerFactory.getLogger(MetricUtil.class);

	/**
	 * 等待所有持久化任务完成，避免调用方（尤其是stopMetrics）在数据尚未落库时返回。
	 * 中断时恢复中断标志并终止后续等待，不能恢复标志后继续阻塞等待，否则线程无法按时退出。
	 * @param futures
	 */
	public static void awaitFutures(List<Future> futures){
		if(futures == null || futures.isEmpty())
			return;
		for(Future future:futures){
			if(future == null)
				continue;
			try {
				future.get();
			}
			catch (InterruptedException e){
				Thread.currentThread().interrupt();
				logger.warn("Wait metrics persistent interrupted, unfinished persistent tasks:{}.", futures.size());
				break;
			}
			catch (ExecutionException e){
				logger.error("Metrics persistent failed.", e.getCause() != null ? e.getCause() : e);
			}
		}
	}

	/**
	 * 提交持久化任务，提交失败（线程池已经停止或者触发拒绝策略）只记录日志，不向调用方抛出异常。
	 * 调用方可能是数据处理线程，指标持久化属于附属流程，不能因为提交失败打断数据同步；
	 * 容器数据此时已经从写入区摘除，失败意味着这部分指标无法落库，必须通过错误日志暴露出来。
	 * @param metricsPersistent 持久化线程池
	 * @param metrics 待持久化的指标数据
	 * @param scene 提交场景描述，用于日志定位
	 * @return 提交成功的持久化任务，提交失败返回null
	 */
	public static Future persistentQuietly(KeyMetricsPersistent metricsPersistent, Collection<KeyMetric> metrics, String scene){
		try {
			return metricsPersistent.persistent(metrics);
		}
		catch (Throwable e){
			logger.error("Submit metrics persistent failed,scene:{},metrics size:{}", scene, metrics != null ? metrics.size() : 0, e);
			return null;
		}
	}

	/**
	 * 收集时间维度指标数据并转换成持久化批次，所有操作都在调用方持有的分区锁内完成，
	 * 返回的批次由调用方在释放锁之后提交到持久化线程池，避免持锁执行可能阻塞的提交动作。
	 *
	 * @param source 时间维度指标容器
	 * @param freeze true 时冻结内层指标容器，表示该容器已从主容器中移除，后续写入线程需要重新获取容器，
	 *               防止出现"持久化后又继续累加"的孤儿容器
	 * @param batchSize 单个持久化批次的最大数据量
	 * @return 持久化批次
	 * todo need testing
	 */
	public static void collectBatches(List<List<KeyMetric>> batches,Map<String,Map<String,TimeMetric>> source, boolean freeze, int batchSize){
		if(source == null || source.isEmpty())
			return ;
		
		List<KeyMetric> batch = null;
		
		for(Map.Entry<String,Map<String,TimeMetric>> entry : source.entrySet()){
			Map<String,TimeMetric> metricMap = entry.getValue();
			if(metricMap == null)
				continue;
			synchronized (metricMap){
				if(freeze && metricMap instanceof TimeMetricMap){
					TimeMetricMap timeMetricMap = (TimeMetricMap)metricMap;
					if(timeMetricMap.isFrozen())//已经被其他线程接管
						continue;
					timeMetricMap.freeze();
				}
				if(!metricMap.isEmpty()){
					
					if(batch == null){
						batch = new ArrayList<>();
					}
					Iterator<TimeMetric> iterator = metricMap.values().iterator();
					while (iterator.hasNext()){
						if(batch.size() == batchSize){
							batches.add(batch);
							batch = new ArrayList<>();
						}
						batch.add(iterator.next());
					}

					metricMap.clear();
				}
			}
		}
		if(batch != null && batch.size() > 0){
			batches.add(batch);
		}
	}

	public static String handleChannelId(Map data){
//渠道编码
		String chanId = (String) data.get("chanId");
		if(chanId == null || "null".equals(chanId) || "".equals(chanId)){
			return "其他";
		}
		return chanId;
	}
	
	/**
	 * 如果外部没有设置日期格式，则进行初始化，所有类型都会设置年份格式
	 * @param timeWindowType
	 * @param mapData
	 */
	private static void initDateFormat(int timeWindowType,MapData mapData){
	 
		if(mapData.getYearFormat() != null){
			return;
		}
		mapData.setYearFormat(MetricsConfig.getYearFormat());
		if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_YEAR){
			return;
		}
		mapData.setMonthFormat(MetricsConfig.getMonthFormat());
		if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_MONTH){
			return;
		}
		mapData.setWeekFormat(MetricsConfig.getWeekFormat());
		if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_WEEK){
			return;
		}
		mapData.setDayFormat(MetricsConfig.getDayFormat());
		if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_DAY){
			return;
		}
		mapData.setHourFormat(MetricsConfig.getHourFormat());
		if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_HOUR){
			return;
		}
		mapData.setMinuteFormat(MetricsConfig.getMinuteFormat());
		
		if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_MINUTE){
			return;
		}
		
		mapData.setSecondFormat(MetricsConfig.getSecondFormat());
	}
    public static DateFormat getMetricsTimeKeyFormat(int timeWindowType,MapData data){
		initDateFormat(  timeWindowType,  data);
        if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_MINUTE)
            return data.getMinuteFormat();
        else if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_SECOND)
            return data.getSecondFormat();
        else if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_HOUR)
            return data.getHourFormat();
        else if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_DAY)
            return data.getDayFormat();
        else if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_WEEK)
            return data.getWeekFormat();
        else if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_MONTH)
            return data.getMonthFormat();
        else if(timeWindowType == MetricsConfig.TIME_WINDOW_TYPE_YEAR)
            return data.getYearFormat();
        return data.getMinuteFormat();
    }

    public static void buildMetricTimeField(TimeMetric metric, MapData data, Date time){
        DateFormat dateFormat = data.getDayFormat();
        if(dateFormat != null) {
            String day = dateFormat.format(time);
            metric.setDay(day);


        }
        dateFormat = data.getHourFormat();
        if(dateFormat != null) {
            String hour = dateFormat.format(time);
            metric.setDayHour(hour);
        }
        dateFormat = data.getMinuteFormat();
        if(dateFormat != null) {
            String min = dateFormat.format(time);
            metric.setMinute(min);
        }
        dateFormat = data.getSecondFormat();
        if(dateFormat != null) {
            String second = dateFormat.format(time);
            metric.setSecond(second);
        }
        dateFormat = data.getMonthFormat();
        if(dateFormat != null) {
            String month = dateFormat.format(time);
            metric.setMonth(month);
        }
        dateFormat = data.getWeekFormat();
        if(dateFormat != null) {
            String week = dateFormat.format(time);
            metric.setWeek(week);
        }
        dateFormat = data.getYearFormat();
        if(dateFormat != null) {
            String year = dateFormat.format(time);
            metric.setYear(year);
        }

    }
}
