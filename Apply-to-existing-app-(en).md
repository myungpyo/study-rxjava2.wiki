### Applying Reactive Programming to Existing Applications
It is very tough thing to apply reactive functional concept to an existing application.
But RxJava takes us through some common application patterns and ways by which we can enhance them in noninvasive way.

#### From Collections To Observables
An observable<T> can be treated as a data structure itself like iterable<T>.
When there is a method that return java collection, you can convert the return type to observable.
But this cause the changing API interface that can be critical if your system is big enough.
So, this is the reason that you should bring in RxJava as soon as possible.

#### Blocking observable for synchronous code
When you need to convert synchronous code as it is to an observable, you can use Blocking observable.
It can be obtained via `Observable.toBlocking()` method.
BlockingObservable is much more convenient in blocking environments that are inherently unprepared for the asynchronous nature of Observable.

When a subsystem which is using your layer expects collection as return type of API call, you don't have to break your observable system.
Instead, you can use toBlocking() operator like below.

```java
Observable<MailHeader> = mailDao.listHeaders();
List<MailHeader> mailHeaderList = mailDao
                                      .toList()
                                      .toBlocking()
                                      .single();
```

#### Enchant laziness
Do you have eager observable that should act lazily? Then, use this magical operator `defer()`.

```java
public Observable<MailHeader> listMailHeaders() {
    return Observable.defer(() ->
            Observable.from(query("SELECT * FROM MailHeader")));
}
```
Above code illustrates how to give laziness to an eager observable.
However do not be confused its magic. It is not about the asynchronous behavior but the lazy evaluation.

#### Composing observables
When you are implementing fast preview logic, you can easily make things correctly with some observable operators like below.
(Fast preview logic means that it display some of the result pages first, and then load whole pages after that.)
```java
Observable<MailHeader> allUnreadMails(int initialPage) {
    return defer(() -> from(listUnreadMails(initialPage)))
        .concatWith(defer(() ->
            allUnreadMails(initialPage + 1)));
}

```
As using `concatWith()` operator, above code implements fast-preview logic.
`concatWith()` operator executes right side observable when the left side observable has got terminal event.

![ConcatWith](https://raw.github.com/wiki/ReactiveX/RxJava/images/rx-operators/Single.concatWith.png)

As you can see in the above marble diagram, there is no terminal event in the middle of concatenation process although source observable which emits blue event is completed.
Instead of the terminal event, the operator subscribe to the next observable and emits pink one. And then it is finished.

You can also load the whole pages from local mail database continuously like below.
```java
Observable<List<MailHeader>> allMailHeaders = observable
                                .range(0, Integer.MAX_VALUE)
                                .max(this::listMailHeaders)
                                .takeWhile(list -> !list.isEmpty());
```
Above code snippet loads all mail herders until the result list has one or more items.

#### Imperative Concurrency
Most of us uses layers when we architect complex service. Each layer has its own responsibility.
In the layer that handles business logic, we used to use kind of thread pool for handling requests.
For example, we use a thread pool to handle requests which need network access (IO bound job)
If thread pool size is 4, we can only handle 4 network request concurrently.
In addition, you might need to use local database for offline access.
In this situation, you have two options.
One is handling network and local task at one component of the layer, and the other one is making separated component for them.
Previous one is beneficial because it has almost no costs to schedule thread. and also, it's easy to debug the layer.
But latter one is more robust when a component is malfunction because the problematic component never influences its damage on the other component.
Traditionally, developers prefer to use latter one because of its robustness. But it needs to over a variety of difficulties; synchronization between threads, fail over policy, and so on.
But Now, you enter the world of the reactive programming. Let's enjoy it.

Take a look at the realistic and practical use cases.
Assume that you have air conditioner which has 4 sensors; temperature, humidity, pm10 and pm2.5.
This air conditioner will change its mode depends on the air condition that is accumulated from those sensors.

```java
@Test
public void testPracticalSample() {

    AirConditioner airConditioner = new AirConditioner();
    ReactiveSampleApi sampleApi = new ReactiveSampleApi();

    prepareLock();

    Observable.zip(
        sampleApi.loadTemperature(),
        sampleApi.loadHumidity(),
        sampleApi.loadPM10(),
        sampleApi.loadPM2_5(),
        AirQuality::new)
        .repeat(10)
        .take(10)
        .subscribeOn(Schedulers.io())
        .observeOn(Schedulers.computation())
        .subscribe(airConditioner::updateAirQuality, throwable -> releaseLock(), this::releaseLock);

    waitForLock();
}
```

First, we buy an air conditioner from shop. (create object)
And there is already prepared API interface. (ReactiveSampleApi)

Each sensor operates independently (we applied schedulers) and the values from those sensors are zipped with one value called AirQuality.
Then air conditioner controls its mode depends on the air quality.

The result might look like below.

```bash
Air condition is updated : Temperature : 4.2 C, Humidity : 26.3 %, PM10 : 145, PM2.5 : 37
Air conditioning mode has been changed to MODE_AIR_CLEANING
Air condition is updated : Temperature : 13.7 C, Humidity : 24.6 %, PM10 : 94, PM2.5 : 7
Air conditioning mode has been changed to MODE_AIR_CLEANING
Air condition is updated : Temperature : 17.2 C, Humidity : 0.6 %, PM10 : 8, PM2.5 : 47
Air conditioning mode has been changed to MODE_WARMING
Air condition is updated : Temperature : 9.8 C, Humidity : 17.1 %, PM10 : 152, PM2.5 : 22
Air conditioning mode has been changed to MODE_AIR_CLEANING
Air condition is updated : Temperature : 16.3 C, Humidity : 33.6 %, PM10 : 0, PM2.5 : 25
Air conditioning mode has been changed to MODE_WARMING
Air condition is updated : Temperature : 8.7 C, Humidity : 76.8 %, PM10 : 22, PM2.5 : 28
Air conditioning mode has been changed to MODE_DEHUMIDIFYING
Air condition is updated : Temperature : 15.7 C, Humidity : 24.6 %, PM10 : 193, PM2.5 : 81
Air conditioning mode has been changed to MODE_AIR_CLEANING
Air condition is updated : Temperature : 5.6 C, Humidity : 15.2 %, PM10 : 29, PM2.5 : 15
Air conditioning mode has been changed to MODE_WARMING
Air condition is updated : Temperature : 38.9 C, Humidity : 17.1 %, PM10 : 190, PM2.5 : 1
Air conditioning mode has been changed to MODE_AIR_CLEANING
Air condition is updated : Temperature : 6.8 C, Humidity : 70.1 %, PM10 : 134, PM2.5 : 66
Air conditioning mode has been changed to MODE_AIR_CLEANING
```

For more specific implementation, see this test case
[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/PracticalSampleTest.java)


*Tip!* : ignoreElement() operator
[TestCase](https://github.com/myungpyo/study-rxjava2/blob/master/app/src/test/java/com/smp/rx2playground/OperatorIgnoreElementTest.java)
```java
Observable.range(1, 10)
    .ignoreElements()
    .doOnError((error) -> System.out.println("Error"))
    .subscribe(() -> System.out.println("Complete"));
```
In case of you just want to know whether the task is done without error or not, you can use `ignoreElement()` operator.


#### Replacing callbacks with streams
In real legacy world, there are lots of synchronous network or database calls.
It is worth to wrap those calls as Observable because you can make it as lazy one.
Also, imagine that you have a data which is changed continuously.
So, you implement producer-consumer pattern for supporting that.
This might look like below.

```java
interface DataSetChangedObserver<T> {
    void onDataSetChanged(T data)
}

class DataService<Integer> {
    List<DataSetChangedObserver<Integer>> observers = ...
    
    public void refreshData(int options) {
        ...
        Integer result = api.refresh(options)
        if (result > 100) {
            return;
        }
        
        for (DataSetChangedObserver observer : observers) {
            oberver.onDataSetChanged(result);
        }
    }
    
    public void register(DataSetChangedObserver<Integer> observer) {
        ...
    }
    
    public void unregister(DataSetChangedObserver<Integer> observer) {
        ...
    }
}
```

DataService class looks like hot observable. Anyone who want to be notified when the data is changed has to register to this class.
And when it is not interested in the data, it has to unregister from it.

DataService class notifies all of the registered observers when the refreshed data reached.

This verbosely implemented code snippet can be replaced with Observable (especially, PublishSubject) like below.

```java
class DataService<Integer> {
    PublishSubject<Integer> subject = PublishSubject.create();
    
    public DataService() {
        this.subject = PublishSubject.create().filter(value -> value < 100);
    }
    
    public void refreshData(int options) {
        ...
        subject.onNext(result);
    }
    
    public void register(DataSetChangedObserver<Integer> observer) {
        ...
    }
    
    public void unregister(DataSetChangedObserver<Integer> observer) {
        ...
    }
}

```

But do not abuse subject or it can be problematic. Instead, you can implement above code as Observable.create().
Of course, you should add applicable error handler to the observable.

#### Make polling to pushing as a client side
Imagine that you have to check some data in order to know whether it is changed or not.
If it luckily supports pushing mechanism, all you have to do is just listening to it.
But if not, you have to check the data every a few seconds.
In this case, you can transform this API to be supporting pushing mechanism as a client side.

Look at the below code snippet.
```java
Observable
    .interval(1000, TimeUnit.MILLISECONDS)
    .map(x -> refreshData())
    .distinctUntilChanged()
```

Below is a marble diagram for distinctUntilChanged() operator.
![DistinctUntilChanged](http://reactivex.io/documentation/operators/images/distinctUntilChanged.png)

This observable emits events every 1 second and call refreshData() method as mapping.
But subscribers who are subscribing this observable just receive data when the data is changed.
This is because of the operator; distinctUntilChanged().

Even further, you can implement your own humble new file notifier with distinct() operator.
```java
File specificDirectory = ...;

Observable<Item> observeNewItems() { return Observable
                .interval(1, TimeUnit.SECONDS)
                .flatMapIterable(x -> specificDirectory.listFiles())
                .distinct();
}
```
the distinct() operator will cache all the emitted values and eliminate duplicates.

Below is a marble diagram for distinct() operator.
![DistinctUntilChanged](http://reactivex.io/documentation/operators/images/distinct.png)
