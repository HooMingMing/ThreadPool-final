#pragma once
#ifndef THREADPOOL(FINAL)_H	
#define THREADPOOL(FINAL)_H	

#include <iostream>
#include <vector>
#include <queue>
#include <memory>
#include <atomic>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <unordered_map>
#include <future>
#include <thread>
#include <chrono>

const int TASK_MAX_THRESHHOLD = 2; // INT32_MAX; //任务队列上限阈值设置为四个字节的整型上限值
const int THREAD_MAX_THRESHHOLD = 10; //线程数量上限阈值设置为10
const int THREAD_MAX_IDLE_TIME = 10; //线程最大的空闲时间10s

//线程池思路：
//首先回归线程池类型：1. 首先要有容器来存放线程池中的线程对象;
// 2.在任务队列当中，因为用户传进来可能会是一个临时的任务，那它的生命周期就无法保证，所以我们不能采用裸指针，要用强势一点的智能指针

/*
有些场景是希望能够获取线程执行任务的返回值
举例：
1+...+30000的和
thread1 : 1+...+10000
thread2 : 10001+...+20000
....

main thread:给每一个线程分配计算区间，并等待他们算完返回结果并合并算出最终结果
*/

/*
Any类的构建（任意的其他类型）
【拆解：1.任意的其他类型不就是模板template；
		2.这个类型是动态的指向其他类型，不就是基类指针指向派生类对象】
Any类型可以接收任意数据类型
*/

//线程池支持的模式
enum  class PoolMode
{
	MODE_FIXED,		//固定线程数
	MODE_CACHED		//动态线程数(可动态增长)	
};

//线程类型
class Thread
{
public:
	//线程函数对象类型
	using ThreadFunc = std::function<void(int)>;

	//线程构造函数
	Thread(ThreadFunc func)
		: func_(func)
		, threadId_(generateId_++)
	{}

	//线程析构函数
	~Thread() = default;

	//启动线程
	void start()
	{
		//创建一个线程来执行一个线程函数
		std::thread t(func_, threadId_);//对于C++11来说，线程对象t 和线程函数func_
		t.detach();//分离线程，线程和线程对象分离 pthread_detach pthread_t 设置成分离线程
	}

	//获取线程id
	int getId() const
	{
		return threadId_;
	}

private:
	ThreadFunc func_;
	static int generateId_;
	int threadId_; //保存线程id
};

int Thread::generateId_ = 0;

//线程池类型
class ThreadPool
{
public:
	//线程池构造函数
	ThreadPool()
		: initThreadSize_(4)
		, taskSize_(0)
		, idleThreadSize_(0)
		, curThreadSize_(0)
		, taskQueMaxThreshHold_(TASK_MAX_THRESHHOLD)
		, threadSizeThreshHold_(THREAD_MAX_THRESHHOLD)
		, poolMode_(PoolMode::MODE_FIXED)
		, isPoolRunning_(false)
	{}

	//线程池析构函数	
	~ThreadPool()
	{
		isPoolRunning_ = false;
		//等待线程池里面所有的线程返回就结束  有两种状态：阻塞 &正在执行任务中
		std::unique_lock<std::mutex> lock(taskQueMtx_);
		notEmpty_.notify_all();
		exitCond_.wait(lock, [&]()-> bool {return threads_.size() == 0; });//问题，这里会导致主线程阻塞
	}

	//设置线程池模式
	void setMode(PoolMode mode)
	{
		if (checkRunningState())
			return;
		poolMode_ = mode;
	}

	//设置task任务队列上限阈值
	void setTaskQueMaxThreshHold(int threshhold)
	{
		if (checkRunningState())
			return;
		taskQueMaxThreshHold_ = threshhold;
	}

	//设置线程池cached模式下线程阈值
	void setThreadSizeThreshHold(int threshhold) 
	{
		if (checkRunningState())
			return;
		if (poolMode_ == PoolMode::MODE_CACHED)
		{
			threadSizeThreshHold_ = threshhold;
		}
	}

	//给线程池提交任务
	//使用可变参模板编程，让submittask可以接收任意任务函数和任意数量的参数
	//Pool.submitTask(sum1,10,20);
	//返回future<>
	template<typename Func,typename... Args>
	auto submitTask(Func&& func,Args&&... args)-> std::future<decltype(func(args...))> 
	{
		//打包任务，放入任务队列里面
		using RType = decltype(func(args...));
		auto task = std::make_shared<std::packaged_task<RType()>>(
			std::bind(std::forward<Func>(func), std::forward<Args>(args)...));//利用绑定器把参数绑定到函数对象里面，因为func又引用折叠不清楚是左值还是右值，虽然本质上都是左值，但是我们需要用完美转发std::forward
		std::future<RType> result = task->get_future();

		//获取锁
		std::unique_lock<std::mutex> lock(taskQueMtx_);
		//用户提交任务，阻塞时间最长不超过1s，否则判断提交任务失败，返回
		if (!notFull_.wait_for(lock, std::chrono::seconds(1),
			[&]()->bool { return taskQue_.size() < (size_t)taskQueMaxThreshHold_; })) //lambda表达式
		{
			//表示notFull_等待1s，条件依然没有满足
			std::cerr << "task queue is full,submit task fail." << std::endl;
			auto task = std::make_shared<std::packaged_task<RType()>>(
				[]()->RType {return RType(); });
			(*task)();
			return task->get_future();
		}

		//如有空余则把任务放入任务队列
		//taskQue_.emplace(sp);
		//using Task  = std::function<void()>;
		taskQue_.emplace([task]() {(*task)();} );
		taskSize_++;

		//因为新放了任务，任务队列肯定不空，在notEmpty_通知，赶快分配任务执行线程
		notEmpty_.notify_all();

		//cached模式，任务处理比较紧急，场景小而快的任务   需要根据任务数量和空闲线程的数量，判断是否需要创建新线程
		if (poolMode_ == PoolMode::MODE_CACHED
			&& taskSize_ > idleThreadSize_
			&& curThreadSize_ < threadSizeThreshHold_)
		{
			std::cout << ">>> create new thread..." << std::endl;
			//创建新线程对象
			auto ptr = std::make_unique<Thread>(std::bind(&ThreadPool::threadFunc, this, std::placeholders::_1));
			int threadId = ptr->getId();
			threads_.emplace(threadId, std::move(ptr));	//因为unique_ptr是不允许进行普通的拷贝构造，那么我们就需要转移
			threads_[threadId]->start();//启动线程
			//修改线程个数相关的变量
			curThreadSize_++;
			idleThreadSize_++;
		}

		//返回任务的Result对象
		/*return task->getResult();*/
		return result;
	}

	//开启线程池
	void start(int initThreadSize = std::thread::hardware_concurrency())
	{
		//设置线程池的运行状态
		isPoolRunning_ = true;
		//记录初始线程个数
		initThreadSize_ = initThreadSize;
		curThreadSize_ = initThreadSize;

		//创建线程对象
		for (int i = 0; i < initThreadSize_; i++)
		{
			//创建thread线程函数对象的时候，把线程函数给到thread线程对象
			auto ptr = std::make_unique<Thread>(std::bind(&ThreadPool::threadFunc, this, std::placeholders::_1));
			//裸指针情况下new出来threads_.emplace_back(new Thread(std::bind(&ThreadPool::threadFunc,this)));
			//threads_.emplace_back(std::move(ptr));	//因为unique_ptr是不允许进行普通的拷贝构造，那么我们就需要转移
			int threadId = ptr->getId();
			threads_.emplace(threadId, std::move(ptr));
		}

		//启动所有线程 std::vector<Thread *> thread_s;
		for (int i = 0; i < initThreadSize_; i++)
		{
			threads_[i]->start();//需要执行一个线程函数
			idleThreadSize_++; //记录初始空闲线程的数量
		}
	}

	


	ThreadPool(const ThreadPool&) = delete;
	ThreadPool& operator = (const ThreadPool&) = delete;

private:
	//定义线程函数
	void threadFunc(int threadid)
	{
		auto lastTime = std::chrono::high_resolution_clock().now();
		//线程一直进行消费工作的，肯定用for循环
		for (;;)//死循环
		{
			Task task;
			{
				//先获取互斥锁
				std::unique_lock<std::mutex> lock(taskQueMtx_);
				std::cout << "thread_id:" << std::this_thread::get_id() << "尝试获取任务..." << std::endl;

				//cached模式下，有可能已经创建了很多线程，但是空闲时间超过60s，应该把多余线程结束回收掉
				//当前时间 - 上一次线程执行的时间 > 60s
				//每一秒钟返回一次  怎么区分超时返回还是有任务待执行返回
				while (taskQue_.size() == 0)
				{
					if (!isPoolRunning_)
					{
						//结束线程
						threads_.erase(threadid);//注意不要传入std::this_thread::getId()不一样的
						std::cout << "thread id:" << std::this_thread::get_id() << "exit!" << std::endl;
						exitCond_.notify_all();
						return;
					}

					if (poolMode_ == PoolMode::MODE_CACHED)
					{
						//条件变量超时返回
						if (std::cv_status::timeout ==
							notEmpty_.wait_for(lock, std::chrono::seconds(1)))
						{
							auto now = std::chrono::high_resolution_clock().now();
							auto dur = std::chrono::duration_cast<std::chrono::seconds>(now - lastTime);
							if (dur.count() >= THREAD_MAX_IDLE_TIME
								&& curThreadSize_ > initThreadSize_)
							{
								//线程超时时开始回收线程
								//记录线程数量的相关变量的值修改
								//把线程对象从线程列表容器中删除  没有办法将threadFunc 《=》 thread 对象一一匹配
								//threadid =》 thread对象 -》删除
								threads_.erase(threadid);//注意不要传入std::this_thread::getId()不一样的
								curThreadSize_--;
								idleThreadSize_--;
								std::cout << "thread id:" << std::this_thread::get_id() << "exit!" << std::endl;
								return;
							}
						}
					}
					else
					{
						//等待notEmpty条件
						notEmpty_.wait(lock);
					}

					//与cached模式超时回收不同，这里是整个线程池要结束，回收线程资源
				}

				idleThreadSize_--;
				std::cout << "thread_id:" << std::this_thread::get_id() << "获取任务成功..." << std::endl;
				//如果不空，从任务队列中取队列
				task = taskQue_.front();
				taskQue_.pop();
				taskSize_--;

				//如果依然有剩余任务，继续通知其他的线程执行任务
				if (taskQue_.size() > 0)
				{
					notEmpty_.notify_all();
				}

				//取出一个任务后得通知其他线程可以继续提交生产任务
				notFull_.notify_all();
			}	//获取任务之后就应该把锁释放掉

				//当前线程负责执行这个任务
			if (task != nullptr)
			{
				task();//执行function<void()>;
			}

			idleThreadSize_++;
			lastTime = std::chrono::high_resolution_clock().now();//更新线程执行完任务的时间
		}
	}

	//检查pool的运行状态
	bool checkRunningState() const 
	{
		return isPoolRunning_;
	}

private:
	std::unordered_map<int, std::unique_ptr<Thread>> threads_;//线程列表
	
	size_t initThreadSize_;	//初始线程数
	int threadSizeThreshHold_;//线程数量上限阈值
	std::atomic_int curThreadSize_;//记录当前线程池里面线程的总数量
	std::atomic_int idleThreadSize_;//记录空闲线程的数量

	//Task任务 =》函数对象
	using Task = std::function<void()>;
	std::queue<Task> taskQue_; //任务队列
	std::atomic_int taskSize_;//任务数量
	int taskQueMaxThreshHold_;//任务队列最大阈值

	std::mutex taskQueMtx_;//任务队列互斥锁,保证任务队列的线程安全
	std::condition_variable notFull_; //表示任务队列不满
	std::condition_variable notEmpty_;//表示任务队列不空
	std::condition_variable exitCond_;//表示等待线程资源全部回收

	PoolMode poolMode_;//当前线程池的工作模式模式
	std::atomic_bool isPoolRunning_;//表示当前线程池的启动状态

};

#endif
