package org.frameworkset.tran.jobflow;
/**
 * Copyright 2025 bboss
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

import org.apache.commons.collections.CollectionUtils;
import org.frameworkset.tran.jobflow.context.*;
import org.frameworkset.tran.jobflow.listener.JobFlowNodeListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.TimeoutException;

/**
 * 顺序执行的复合流程节点
 * @author biaoping.yin
 * @Date 2025/3/31
 */
public class SequenceJobFlowNode extends CompositionJobFlowNode{
    private static Logger logger = LoggerFactory.getLogger(SequenceJobFlowNode.class);

    private JobFlowNode headerJobFlowNode;    
    
    private SequenceJobFlowNodeContext sequenceJobFlowNodeContext;

    /**
     * 静态链表的最后一个节点，用于在周期调度场景下截断动态节点。
     * 在 build() 完成后设置，removeDynamicNodes() 时将其 nextJobFlowNode 置 null。
     */
    private JobFlowNode staticTailNode;

    /**
     * 是否有静态 header 节点。
     * 如果为 false，说明完全依赖动态节点，每轮执行前需将 headerJobFlowNode 置 null。
     */
    private boolean hasStaticHeader = false;

    public SequenceJobFlowNode(){
        this.jobFlowNodeType = JobFlowNodeType.SEQUENCE;
        
        sequenceJobFlowNodeContext = new SequenceJobFlowNodeContext(this);
        this.jobFlowNodeContext = sequenceJobFlowNodeContext;
    }

    /**
     * 设置静态链表尾节点，在 build() 完成后调用。
     * @param staticTailNode 静态链表的最后一个节点
     */
    public void setStaticTailNode(JobFlowNode staticTailNode) {
        this.staticTailNode = staticTailNode;
    }

    /**
     * 设置是否有静态 header 节点，在 build() 完成后调用。
     * @param hasStaticHeader 是否有静态 header
     */
    public void setHasStaticHeader(boolean hasStaticHeader) {
        this.hasStaticHeader = hasStaticHeader;
    }
	
	public boolean isHasStaticHeader() {
		return hasStaticHeader;
	}
	
	/**
     * 清除上一轮调度周期中动态添加的子节点，防止周期调度场景下节点无限累积。
     * - 如果有静态 header，将 staticTailNode.nextJobFlowNode 置 null，截断动态链表。
     * - 如果没有静态 header（完全依赖动态节点），将 headerJobFlowNode 置 null。
     */
    @Override
    public void removeDynamicNodes() {
        if (hasStaticHeader) {
            if (staticTailNode != null && staticTailNode.getNextJobFlowNode() != null) {
                if(logger.isDebugEnabled()) {
                    logger.debug("SequenceJobFlowNode[{}] truncating dynamic nodes after static tail node[{}].",
                        this.nodeName, staticTailNode.getNodeId());
                }
				staticTailNode.getNextJobFlowNode().stop();
                staticTailNode.setNextJobFlowNode(null);
            }
        } else {
            if (this.headerJobFlowNode != null) {
                if(logger.isDebugEnabled()) {
                    logger.debug("SequenceJobFlowNode[{}] clearing dynamic header node[{}].",
                        this.nodeName, this.headerJobFlowNode.getNodeId());
                }
				this.headerJobFlowNode.stop();
                this.headerJobFlowNode = null;
            }
        }
    }

    public SequenceJobFlowNodeContext getSequenceJobFlowNodeContext() {
        return sequenceJobFlowNodeContext;
    }

    public void setHeaderJobFlowNode(JobFlowNode headerJobFlowNode) {
        this.headerJobFlowNode = headerJobFlowNode;
        this.headerJobFlowNode.setContainerSequenceJobFlowNodeContext(this.sequenceJobFlowNodeContext);
        headerJobFlowNode.setCompositionJobFlowNode(this);
        
    }
    /**
     * 作业工作流每次调度执行串行分支节点时，重置串行分支节点执行状态
     */
    public void reset(){
        if(this.headerJobFlowNode != null){
            this.headerJobFlowNode.reset();
        }
        super.reset();
    }
    public JobFlowNodeExecuteContext buildJobFlowNodeExecuteContext() {
        return new SequenceJobFlowNodeExecuteContext(this);
    }
    /**
     * 启动流程当前节点
     */
    @Override
    public ExecuteResult execute(JobFlowNodeExecuteContext jobFlowNodeExecuteContext,JobFlowCyclicBarrier barrier){
        this.jobFlowNodeExecuteContext = jobFlowNodeExecuteContext;
		this.compositionJobFlowNodeBuilder.handleDynamicNodeBuilders(jobFlowNodeExecuteContext);
        ExecuteResult executeResult = new ExecuteResult();
        SequenceJobFlowNodeExecuteContext sequenceJobFlowNodeExecuteContext = (SequenceJobFlowNodeExecuteContext) jobFlowNodeExecuteContext;   
//        headerJobFlowNode.setContainerSequenceJobFlowNodeExecuteContext(sequenceJobFlowNodeExecuteContext);
        sequenceJobFlowNodeExecuteContext.updateJobFlowNodeStatus(JobFlowNodeStatus.STARTED);
        nodeStart();
        if(barrier != null) {
            try {
                barrier.await();
            } catch (InterruptedException e) {
            } catch (BrokenBarrierException e) {
            } catch (TimeoutException e) {
            }
        }
        jobFlow.getJobFlowContext().pauseAwait(this);
        JobFlowContext jobFlowContext = this.jobFlow.getJobFlowContext();
        AssertResult assertResult = jobFlowContext.assertStopped();
        if(assertResult.isTrue())
        {
            logger.info("AssertStopped: true,ignore execute {}.",this.getJobFlowNodeInfo());
            return executeResult;
//            nodeComplete(null,true);
        }
        else if(assertTrigger()) {
//            jobFlowNodeExecuteContext = new SequenceJobFlowNodeExecuteContext(this);
            if (headerJobFlowNode == null) {
                throw new JobFlowException(this.getJobFlowNodeInfo()+":headerJobFlowNode is null.");
            } else {
                logger.info("Start {} begin.",this.getJobFlowNodeInfo());
//                for (int i = 0; i < jobFlowNodes.size(); i++) {
//                    JobFlowNode jobFlowNode = jobFlowNodes.get(i);
//                    if(jobFlowNode.start())
//                        startNodes.increament();
//                }                
                if(CollectionUtils.isNotEmpty(this.jobFlowNodeListeners)){
                    for(JobFlowNodeListener jobFlowNodeListener:jobFlowNodeListeners){
                        
                        try {
                            jobFlowNodeListener.beforeExecute(jobFlowNodeExecuteContext);
                        }
                        catch (Exception e){
                            logger.warn(this.getJobFlowNodeInfo()+"JobFlowNodeListener.beforeExecute failed:",e);
//                            throw new JobFlowException(this.getJobFlowNodeInfo()+" JobFlowNodeListener.beforeExecute failed:",e);
                        }
                    }
                }
                JobFlowNode jobFlowNode = headerJobFlowNode;
                ExecuteResult nodeExecuteResult = null;
                JobFlowNode currentJobFlowNode = null;
                do {
                    currentJobFlowNode = jobFlowNode;
                    JobFlowNodeExecuteContext _jobFlowNodeExecuteContext = jobFlowNode.buildJobFlowNodeExecuteContext();
                    _jobFlowNodeExecuteContext.setContainerSequenceJobFlowNodeExecuteContext(sequenceJobFlowNodeExecuteContext);
                    //todo call assertTrigger 
                    nodeExecuteResult = jobFlowNode.execute(_jobFlowNodeExecuteContext);
                    if(jobFlowContext.assertStopped().isTrue()){
                        break;
                    }
                    if(nodeExecuteResult.isIgnoreNextNodeExecute()){
                        break;
                    }
                    jobFlowNode = jobFlowNode.getNextJobFlowNode();
                    if(jobFlowNode == null){
                        break;
                    }
                }while (true);
//                logger.info("Execute SequenceJobFlowNode[id={},name={}] complete.",this.getNodeId(),this.getNodeName());
//                this.nodeComplete( null);
                this.brachComplete(currentJobFlowNode,null);
            }
            executeResult.setResultFlag(true);
            return executeResult;
        }
        else{
//            jobFlowNodeExecuteContext = new SequenceJobFlowNodeExecuteContext(this);
            if(CollectionUtils.isNotEmpty(this.jobFlowNodeListeners)){
                for(JobFlowNodeListener jobFlowNodeListener:jobFlowNodeListeners){
                    
                    try {
                        jobFlowNodeListener.beforeExecute(jobFlowNodeExecuteContext);
                    }
                    catch (Exception e){
                        logger.warn(this.getJobFlowNodeInfo()+"JobFlowNodeListener.beforeExecute failed:",e);
//                        throw new JobFlowException(this.getJobFlowNodeInfo()+" JobFlowNodeListener.beforeExecute failed:",e);
                    }
                }
            }
            logger.info("AssertTrigger: false,ignore execute {}.",this.getJobFlowNodeInfo());
            executeResult.setIgnoreNextNodeExecute(true);
            nodeComplete(null,true);
        }
        return executeResult;
        
    }

    /**
     * 停止流程当前节点
     */
    @Override
    public void stop() {
        //节点未执行，无需stop
        if(jobFlowNodeExecuteContext == null){
            return;
        }

        if(this.jobFlowNodeExecuteContext.assertStoped()){
            return;
        }
		if(logger.isDebugEnabled()) {
			logger.debug("Stop {} begin.", this.getJobFlowNodeInfo());
		}
        jobFlowNodeExecuteContext.updateJobFlowNodeStatus(JobFlowNodeStatus.STOPPING);
        try {
//            for (int i = 0; jobFlowNodes != null && i < jobFlowNodes.size(); i++) {
//                JobFlowNode jobFlowNode = jobFlowNodes.get(i);
//                jobFlowNode.stop();
//            }
            SequenceJobFlowNodeExecuteContext sequenceJobFlowNodeExecuteContext = (SequenceJobFlowNodeExecuteContext) this.jobFlowNodeExecuteContext;
            sequenceJobFlowNodeExecuteContext.stop();
            if(headerJobFlowNode != null) {
                this.headerJobFlowNode.stop();
            }
        }
        catch (Exception e){
            logger.warn("Stop "+this.getJobFlowNodeInfo()+" failed:",e);
        }
        jobFlowNodeExecuteContext.updateJobFlowNodeStatus(JobFlowNodeStatus.STOPED);
		if(logger.isDebugEnabled()) {
			logger.debug("Stop {} complete.", this.getJobFlowNodeInfo());
		}
        if(CollectionUtils.isNotEmpty(this.jobFlowNodeListeners)){
            for(JobFlowNodeListener jobFlowNodeListener:jobFlowNodeListeners){
                try {
                    jobFlowNodeListener.afterEnd(this);
                }
                catch (Exception e){
                    logger.warn(this.getJobFlowNodeInfo()+"JobFlowNodeListener.afterEnd failed:",e);
//                    throw new JobFlowException(this.getJobFlowNodeInfo()+" JobFlowNodeListener.afterEnd failed:",e);
                }
            }
        }
        if(this.nextJobFlowNode != null){
            this.nextJobFlowNode.stop();
        }
//        if(this.nextJobFlowNode != null){
//            try {
//                this.nextJobFlowNode.stop();
////                logger.warn("Stop nextJobFlowNode of["+this.getNodeName()+"] complete.");
//            }
//            catch (Exception e){
//                logger.warn("Stop nextJobFlowNode[id="+nextJobFlowNode.getNodeId()+",name="+nextJobFlowNode.getNodeName()+"] failed:",e);
//            }
//        }
    }

     
    /**
     * 串行分支全部完成是回调
     *
     * @param jobFlowNode
     * @param e
     */
    @Override
    public void brachComplete(JobFlowNode jobFlowNode, Throwable e) {
        this.nodeComplete(e,false);
    }

 
    /**
     * 暂停流程节点
     */
    @Override
    public void pause() {
        //节点未执行，无需暂停
        if(jobFlowNodeExecuteContext == null){
            return;
        }
        SequenceJobFlowNodeExecuteContext sequenceJobFlowNodeExecuteContext = (SequenceJobFlowNodeExecuteContext) this.jobFlowNodeExecuteContext;
        sequenceJobFlowNodeExecuteContext.pause();
        sequenceJobFlowNodeExecuteContext.updateJobFlowNodeStatus(JobFlowNodeStatus.PAUSE);
//        for (int i = 0; jobFlowNodes != null && i < jobFlowNodes.size(); i++) {
//            JobFlowNode jobFlowNode = jobFlowNodes.get(i);
//            jobFlowNode.pause();
//        }
    }

    /**
     * 唤醒暂停流程节点
     */
    @Override
    public void consume() {
//        for (int i = 0; jobFlowNodes != null && i < jobFlowNodes.size(); i++) {
//            JobFlowNode jobFlowNode = jobFlowNodes.get(i);
//            jobFlowNode.consume();
//        }
        //节点未执行，无需唤醒
        if(jobFlowNodeExecuteContext == null){
            return;
        }
        SequenceJobFlowNodeExecuteContext sequenceJobFlowNodeExecuteContext = (SequenceJobFlowNodeExecuteContext) this.jobFlowNodeExecuteContext;
        sequenceJobFlowNodeExecuteContext.updateJobFlowNodeStatus(JobFlowNodeStatus.RUNNING);
        sequenceJobFlowNodeExecuteContext.consume();
    }
}
