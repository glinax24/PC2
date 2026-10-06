package practika1;

public class Main {

    public static void main(String[] args)  throws InterruptedException{

        // Функция f(x) = 2x
        myFunc function = x -> 2 * x;

        // Последовательное вычисление интеграла
        double resultSequential = integrateSequential(
                function, 0, 2, 10000
        );

        // Параллельное вычисление интеграла
        double resultParallel = integrateParallel(
                function, 0, 2, 10000, 4
        );

        System.out.println("Последовательно: " + resultSequential);
        System.out.println("Параллельно: " + resultParallel);
    }


    // Последовательный метод
    public static double integrateSequential(
            myFunc function,
            double a,
            double b,
            int n
    ) {
        double h = (b - a) / n; //шаг
        double sum = 0;

        for (int i = 0; i < n; i++) {
            double x = a + i * h;
            double s = function.calculate(x)*h; //находим площадь маленького кусочка
            sum += s;
        }

        return sum; //получаем приблженное значение интеграла
    }


    // Параллельный метод
    public static double integrateParallel(
            myFunc function,
            double a,
            double b,
            int n,
            int threadCount //кол-во потоков
    ) throws InterruptedException {

        double h = (b - a) / n; //шаг

        int part = n / threadCount; //сколько итераций получает 1 поток

        IntegralThread[] threads = new IntegralThread[threadCount]; //массив с потоками

        // Создаём потоки
        for (int i = 0; i < threadCount; i++) {

            //распределям итерации у потоков
            int start = i * part; //начало работы потока
            int end = (i + 1) * part; //конец работы потока

            threads[i] = new IntegralThread( //создаем поток
                    function,
                    a,
                    h,
                    start,
                    end
            );

            threads[i].start(); //запускаем поток
        }

        // Ждём окончания потоков
        for (int i = 0; i < threadCount; i++) {
            threads[i].join();
        }

        // Собираем результаты из run()
        double sum = 0;

        for (int i = 0; i < threadCount; i++) {
            sum += threads[i].getResult();
        }

        return sum; //значение интеграла
    }
}



// создаем класс потока


class IntegralThread extends Thread {

    private myFunc function;
    private double a;
    private double h;
    private int start;
    private int end;

    private double result;

    public IntegralThread(
            myFunc function,
            double a,
            double h,
            int start,
            int end
    ) {
        this.function = function;
        this.a = a;
        this.h = h;
        this.start = start;
        this.end = end;
    }

    @Override
    public void run() {

        double sum = 0;

        for (int i = start; i < end; i++) {

            double x = a + i * h;

            sum += function.calculate(x)*h; //находим площадь маленького прямоугольничка
        }

        result = sum;
    }

    public double getResult() {
        return result;
    }
}