#include "ThreadPool(final).h"
#include <iostream>
#include <functional>
#include <thread>
#include <future>
#include <chrono>
using namespace std;



	//如何能让线程池提交任务更加方便
	//1. Pool.submitTask(sum1,10,20)
	//   Pool.submitTask(sum2,1,2,3)
	//   submitTask:可变参模板编程
	//2. 我们自己早了一个Result以及相关的类型，代码多
	//   C++11 线程库  thread【只能执行，没办法很容易的获取返回值】   packaged_task(function函数对象)【获取thread的返回值】    async【直接获取返回值】
	//   使用future来代替result节省线程池代码


int sum1(int a, int b)
{
	this_thread::sleep_for(chrono::seconds(2));
	return a + b;
}

int sum2(int a, int b, int c)
{
	this_thread::sleep_for(chrono::seconds(2));
	return a + b + c;
}

int main()
{
	ThreadPool pool;
	//pool.setMode(PoolMode::MODE_CACHED);
	pool.start(2);

	future<int> r1 = pool.submitTask(sum1, 1, 2);
	future<int> r2 = pool.submitTask(sum2, 1, 2, 3);
	future<int> r3 = pool.submitTask([](int b, int e)->int {
		int sum = 0; 
		for (int i = b; i <= e; i++)
			sum += i;
		return sum;
		}, 1, 100);
	future<int> r4 = pool.submitTask([](int b, int e)->int {
		int sum = 0;
		for (int i = b; i <= e; i++)
			sum += i;
		return sum;
		}, 1, 100);
	future<int> r5 = pool.submitTask([](int b, int e)->int {
		int sum = 0;
		for (int i = b; i <= e; i++)
			sum += i;
		return sum;
		}, 1, 100);
	std::cout << r1.get() << std::endl;
	std::cout << r2.get() << std::endl;
	std::cout << r3.get() << std::endl;
	std::cout << r4.get() << std::endl;
	std::cout << r5.get() << std::endl;
	//packaged_task<int(int, int)> task(sum1);//查看源码发现delete了左值的拷贝构造，所以和unique_ptr一样要move
	//// future <=> Result

	//future<int> res = task.get_future();
	//// task(10,20);
	//thread t(std::move(task), 10, 20);
	//t.detach();//分离线程

	//cout << res.get() << endl;
	/*thread t1(sum1, 10, 20);
	thread t2(sum2, 1, 2, 3);
	t1.join();
	t2.join();*/
}